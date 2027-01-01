# Seeded-defect recall

The harness is measured by whether it catches known product-bug classes when they
come back, on every engine where the code path exists. "The gate found nothing" is
not that measurement; this is.

Each class is a **source patch** under `dev/seeded/`, or a **switch**. The runner applies a
patch to a scratch worktree, builds that tree, runs only the cells declared to catch it, and
records whether they went red.

A seed with `switch: <name>` has no patch: its defect is a `seeded!("<name>", defect, good)`
site in `src/`. `seeded!` expands to `good` unless the cargo feature `seeded` is on, so a
build without the feature holds no defect code (`crates/rivet-core/src/seeded.rs`). The runner builds the clean
tree once with `--features seeded`, runs the cells with `RIVET_SEED` unset (the control), then
once per switch with `RIVET_SEED=<name>`. A row naming a switch the source lacks, and a source
switch no row names, are both reported. A seed whose defect changes a signature or a `const`,
or spans several statements, stays a patch. Never pass `--all-features` in a gate.

## Running it

```sh
make seeded-recall                                        # every seed, every engine
make seeded-recall SEEDED_ARGS="--seeds committed-every-event --engines postgres"
uv run python -m dev.seeded --self-test                   # manifest + grading logic, no build
```

Inside the release gate it is the `seeded_recall` stage, off by default because it
costs one build per patch:

```sh
make release-oracle-full ARGS=--with-seeded-recall        # or RIVET_ORACLE_SEEDED_RECALL=1
```

It needs the live stand: the same services the declared cells need (the CDC
stand, ClickHouse + fake-gcs, Oracle, the Postgres state server for the
migration seed).

What it does, in order:

1. **Manifest check.** `dev/seeded/seeds.yaml` is parsed. Every seed must name every
   engine in its scope, and every declared cell must exist as a `fn` in the tree.
2. **Scratch tree.** A git worktree of `HEAD` at `target/seeded/tree` with its own
   target dir `target/seeded/target`. Both are kept between runs, so later builds are
   incremental. Only `HEAD` is graded; uncommitted work is not. Override the location
   with `RIVET_SEEDED_DIR`. Two more trees, `target/seeded/w1` and `w2`, each with its own
   target dir, build the next patches while the first tree's cells run (`POOL` in
   `dev/seeded/recall.py`); their first build is a cold one, about 7 GB of target each.
3. **STALE check.** `git apply --check` for every patch. If a patch no longer
   applies, the row fails with `seed <name> no longer applies to <file>: update the
   patch`. It is never skipped.
4. **CONTROL.** The union of all declared cells runs once on the unpatched tree. A
   cell that is red, self-skipped or absent here proves nothing, so it is not graded.
   Unless `SKIP_ALLOWED` lists its skip, it also makes `make seeded-recall` and the Nightly
   Recall red; the release gate prints it and fails only on the table below.
5. **One pass per patch.** Patches are graded one at a time in sorted order, cell runs never
   overlap, and only the compiles of later patches overlap a run (up to `POOL` trees; the
   grading and the rows are those of a serial run). The runner snapshots the files the patch touches, applies
   it and builds. The build must say `Compiling rivet-cli`, because a `Fresh` build
   would grade the unpatched binary. Then it runs that patch's control-green cells
   and restores the files from the snapshot (never with `git checkout`), and it
   refuses to go on unless the tree is clean again.
6. **Grade and print** a seed × engine table. Logs go to `target/seeded/logs/`.

The cells run under nextest in the scratch tree, with `--retries 0` and with
`RIVET_BIN_OVERRIDE` removed, so they drive the scratch tree's own patched binary.
`RIVET_TEST_STATE_URL` points at a fresh scratch database next to
`RIVET_GATE_STATE_URL`, which is dropped at exit. The shared stand state database
is never touched.

## On a pull request

A pull request labelled `ready` starts `nightly-recall.yml` on its merge with the base, over part of the seeds
(`python -m dev.seeded.shards --since HEAD^1`, `dev/seeded/touched.py`):

- the seeds its diff touches: a changed ledger entry, a changed function that holds the `seeded!` site or is one of the
  cells, a changed scenario file of a generated cell, a changed patch or a file it patches;
- every switch seed that needs no stack, when the diff changes what the library cells are built from.

A diff that owes no seed starts no build. A seed that only a shared test helper or another crate blinds, and that needs the
stack, is still found by the nightly run alone.

## The run record and the tag rule

Every recall appends one line to `recall-runs.jsonl` in the seeded state dir
(`target/seeded`, or `RIVET_SEEDED_DIR`): the scratch tree's `sha`, whether the run was
`complete` (no `--seeds`, no `--engines`), whether it was `green` (no failed row, the
NOT-GRADED-HERE ceiling held) and whether the repo tree was `dirty`. `catches` names, for each
caught row, the cells that caught it and the panic line each failed on.

A recall refuses at its start, with no record line, when a released binary its environment names
(`RIVET_LEASE_CARRIER_BIN` and the like) is not on disk: `make release-oracle-prev-bin` fetches them.

`python3 dev/pytools/release.py` refuses to tag a sha unless the latest line of that file for
every ledger seed has a green clean-tree run of exactly that sha: a line names the `seeds` it covered,
and the latest line covering a seed decides it, so a later red or dirty run revokes an earlier green.
The devbox half's run and the Nightly Recall's hosted verdict (`recall-verdict` artifact) are read
as one record under `--halves`, which fetches the hosted lines itself. A recall of another commit, a seed no run covers,
a red one, one from a dirty tree and a missing record are each refused.

## What a row means

| status | meaning | gate row |
|---|---|---|
| `CAUGHT` | at least one declared cell that was green on the unpatched tree is red under the seed | PASS |
| `MISSED` | every control-green cell stayed green, or the engine declares `cells: []` (the code path exists and nothing covers it) | FAIL |
| `STALE` | the patch no longer applies, or a declared cell names no test | FAIL |
| `BROKEN` | the patched tree does not build, or cargo did not recompile it. A red build is not a catch. | FAIL |
| `NO-CONTROL` | no declared cell is green on the unpatched tree, so the row grades nothing | FAIL |
| `ABORTED` | a control-green cell was stopped by nextest (TIMEOUT, ABORT, SIGKILL), or by the runner because the whole nextest call hung (HUNG, stacks in the shard's output), or failed because the rig oracle itself crashed (ORACLE-CRASH), instead of failing on an assertion; only a failing assertion catches a seed, so a hang-class seed needs a watchdog test that fails | FAIL |
| `STAND-DOWN` | the cells ran while the stand was down or unreadable (the gate's stand watchdog, or a cell that failed on the stand's own `RIVET-STAND-DOWN <service>:` panic), or a server the live cells need was down before the first cell, and then no cell ran: neither a catch nor a miss | INFRA (the run is NOT GRADED) |
| `OWED` | the row declares `platform:` and this host is another one: its cells exist only there. A DESIGN skip row on the per-run gate, a FAIL on the island that owes it | SKIP (DESIGN) |
| `N/A` | the manifest says why the code path does not exist on this engine | N/A row, held by its reason |

Every `N/A` row is written to the ledger with its reason and counted in the run's output. There is no
global ceiling on the count: the row itself is the bound. `parse_manifest` refuses a `na:` whose reason
is shorter than 30 characters, that carries any other key, or whose engine is not a value of the seed's
scope (read from the Rust enums, or `postgres-state` / `sqlite-state`). Whether the code path really is
absent on that engine is the reviewer's reading: the product holds no machine-readable per-engine
capability table to check it against.

## Platform-only cells

A seed whose cells compile for one platform only (`#[cfg(target_os = "linux")]`) declares `platform: linux`
at the seed level or on an engine. On another host the row is `OWED`, not `NO-CONTROL`: it builds nothing
and runs nothing there. The Linux island owes the grade: `make release-oracle-island` ends with
`verify_seeded_platform_rows`, which runs exactly the rows that declare a platform
(`python -m dev.seeded --platform-rows`) and fails any of them it cannot run on its own host.
The Nightly Gate runs that share as its own part (`make release-oracle-seeded-recall`,
`--island --island-share seeded-recall`); the part `prev-release-compat` runs the measured stages
(`--island-share measured`). The self-test grades that the parts together run every island stage once.

A `MISSED` row is a harness finding. Close it with a cell on that engine; do not
delete the row.

## Adding a seed

1. Pick a bug class from history: a fixed defect whose fix commit you can name.
2. Write the defect as a `seeded!("<seed-name>", defect, good)` site in `src/` (see
   `crates/rivet-core/src/seeded.rs`) and name it in the manifest with `switch: <seed-name>`, at the seed level
   or on an engine. A new seed is never a patch: patch form is frozen, and the seed-recall
   self-test fails a `patch:` row that `dev/seeded/patch_seeds.py` does not list.
   A seed that is still a patch is converted by writing its site, replacing `patch:` with
   `switch:`, deleting `dev/seeded/<seed-name>/` and deleting its line from `PATCH_SEEDS`;
   the self-test fails a ledger line no row uses. The ledger only shrinks.
3. Add the seed to `dev/seeded/seeds.yaml`. Pick the scope of the axis the seed varies
   and list **every** member of it. `source`, `target` and `destination` are read from the Rust
   enums `SourceType`, `LoadTargetKind` and `DestinationType`, so a new variant is a new
   required column; `state` is `postgres-state`, `sqlite-state`. A seed in the code of one
   warehouse loader or one store belongs on `target` or `destination`, with `na:` for the others:
   - `cells: [test_fn, ...]` for the tests expected to catch the seed. Live tests are
     named bare; a unit test is written `lib:<fn>`.
   - A generated cell (one `cells! { body: .. }` table in `tests/live/<scenario>.rs`, unfolded over the `UnitPhase` crash points) is named
     by a selector, never by its generated test id: `{scenario: resilience_batch_crash,
     boundary: after_file_write, engines: all}`. At the seed level, `cells:` is a list of
     selectors and an engine entry `{}` takes the ones that name it (`engines:` is `all` or a
     list); in an engine's own `cells:` list a selector without `engines:` is for that engine.
     The manifest resolves it to `<scenario>::<boundary>::<engine>` and refuses a selector
     whose file, unfolding, crash point or runner cell is missing; the runner of a Mongo single-runner cell is `mongo_single`.
   - `cells: []` where the code path exists but nothing covers it. That row records a
     MISSED, which is the point.
   - `na: <reason>` only where the code path does not exist on that engine.
   - Optionally `lib:` as an extra engine, for an engine-agnostic unit test of a
     shared path. It is reported separately, so it never hides a per-engine gap.
4. Run `uv run python -m dev.seeded --self-test`, then
   `make seeded-recall SEEDED_ARGS="--seeds <seed-name>"`, and check that the row is
   CAUGHT for the reason you expect: read the red cell's log under
   `target/seeded/logs/`.

When the product changes under a patch, the row reports STALE. Re-cut the patch
against the new code. Do not delete the seed.
