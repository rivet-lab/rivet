# ADR-0041: One Verdict for What a Destination Prefix Holds, and One `--resume` Table

- **Status:** Partly implemented (2026-12-26): the verdict, the table and the `--resume` gate of batch exports are on main; `split`, `validate`, the chunked and keyset preambles, CDC and the check of a plain cursor run are not moved (*State on main*). Owner decisions 1 to 8 taken on 2026-12-04.
- **Date:** 2026-12-04
- **Context:** Several commands answer "what is already at this destination prefix, and what may `--resume` do about it?", each from its own evidence. They disagree, and where the evidence is thin the answer is exit 0 over rows that were never delivered (#1342, #1359). The code below was read at `aacbf36` (`main`); nothing here was run by the author of this ADR unless a line says so. The *Context* below is that older code; its paths moved to `crates/rivet-pipeline/src/pipeline/` with ADR-0044.

---

## Context

### What each entry point reads today

| Entry point | Decided in | Evidence it reads | Outcome |
|---|---|---|---|
| `run --resume`, any mode | `check_success_gate_for_resume` (`src/pipeline/finalize.rs:483`), called from `src/pipeline/job.rs:1716` | `_SUCCESS` `head`, and whether the export's newest journaled run failed | `_SUCCESS` and the last run did not fail: `RIVET_DEST_ALREADY_COMPLETE` (exit 5). Reads no part. |
| `run --resume`, range `chunked` with `chunk_checkpoint` | `apply_m8_resume_decisions` (`src/pipeline/chunked/resume_m8.rs:238`), `build_resume_plan` (`src/pipeline/resume_decisions.rs`) | `manifest.json` plus a listing of the prefix: per part Skip, Rewrite, Quarantine; objects no manifest names are quarantined | A manifest that cannot be read, or a destination that cannot be opened, is logged "not fatal" and the run falls back to state only. |
| `run --resume`, range `chunked` without the checkpoint | `src/pipeline/chunked/mod.rs:623` | the stored chunk run | `RIVET_CLI_OPTION_UNSUPPORTED` (usage class, exit 1), also when the prefix is empty. |
| `run --resume`, keyset | `src/pipeline/keyset.rs` (`rehydrate_*` with a destination probe, `committed_pages_gone` at `:1442`) | the state `file_log` plus a probe of the destination | A page gone while a run is interrupted: `RIVET_DEST_COMMITTED_PART_GONE` (exit 5). Per #1342 B the code is not reached after a completed run (reproduced on 0.33.0 and `4630ac7c`, not re-run here). |
| `run --resume`, keyset without the checkpoint | not located in code by the author | per the behaviour matrix | exit 0 with a WARN (matrix, not re-run here). |
| `run --resume`, plain `incremental` | the same `_SUCCESS` gate only | `_SUCCESS`, last run status | No check that a delivered part is still there; a part removed after the run exits 0 and its rows are absent (#1342 A, #1359). |
| `apply --pool` and `run` over several exports | `needs_run` (`src/pipeline/finalize.rs:611`) | `_SUCCESS` `head` of the expanded destination, last run status | The export is skipped silently when both say complete. |
| `apply --pool --split --resume` | `src/pipeline/split.rs` (`list_split_prefix`, `unit_resume` at `:531`) | unit manifest copies under the prefix, and the state checkpoint of each unit | A unit with a manifest copy is skipped. An unlistable prefix refuses with `RIVET_DEST_PREFIX_UNLISTABLE` (`split.rs:283`), the only entry point that refuses on an unreadable prefix. |
| `apply <plan-file> --resume` | `src/pipeline/apply_cmd.rs:60` | none | `--resume` is ignored for a sealed plan, with a log line. |
| `validate` | `src/pipeline/validate_cmd.rs` (`ManifestVerification::legacy`, `settle_recorded_deliveries` at `:325`) | `manifest.json`, and the state's recorded success for the export | No manifest: `legacy_run`, exit 0, unless the state records a success at that prefix (then a lost delivery). |

Two more readers of `_SUCCESS` ask a neighbouring question: the rerun warning for a fresh run into a used prefix (`finalize.rs`, `rerun_warning_message`) and the CDC first-snapshot marker (#1341, #1352).

### What this costs

From the behaviour matrix on 0.33.0 (PostgreSQL, MySQL, Oracle, MongoDB; re-checked on `main` `e1e8a7f6`; not re-run for this ADR): 188 red cells, of which 30 are the product defect "`apply --resume` exits 0 with a part removed" (#1342), 69 are matrix harness or ledger errors, 73 are documented behaviour, 9 are undecided (`--resume` with no checkpoint: range exits 1, keyset exits 0 with a WARN), 7 already pass. SQL Server is run separately.

The decisions disagree on three points that matter:

1. **Which evidence counts.** `_SUCCESS` alone (run, `needs_run`), `_SUCCESS` plus the last run's status, the manifest plus a listing (chunked), the state `file_log` (keyset), manifest copies (split), the manifest alone (`validate`).
2. **What an unreadable prefix means.** `split` refuses; chunked logs "not fatal" and goes on with state only; `needs_run` treats a failed `create_destination` as "no `_SUCCESS`", that is, as an empty prefix.
3. **Whether a delivered part is verified before progress moves or before success is declared.** Only the chunked path and, in an interrupted run, the keyset path. A cursor advance (`settle_incremental_cursor`, `src/pipeline/job.rs:876`) reads no part. `refuse_a_cursor_past_the_manifest` (`src/pipeline/single.rs:300`) reads the manifest's cursor high, not the parts it names.

Related: #1342, #1359, #1364, #1347 (open PR, changes `needs_run`, `check_success_gate_for_resume`, `split::skip_completed` instance by instance), #1341 and #1352 (a `_SUCCESS` written only after the verdict).

---

## Decision

### D1 - One verdict: `PrefixVerdict`

One function inspects a destination prefix for one export (and, for a split unit, one window) and returns a verdict. Every entry point in the table above asks it; none reads `_SUCCESS`, the manifest or the listing for this purpose itself.

Inputs: the destination (one `head` of `_SUCCESS` and `manifest.json`, one listing), the state's records for the stream (run status, `file_log`, chunk run), the export name and window. Output:

| Verdict | Meaning |
|---|---|
| `Absent` | nothing under the prefix, and the state records no successful run of the export there |
| `Untracked` | objects, but no manifest and no `_SUCCESS` that name them |
| `Partial` | a run began and did not finish: parts recorded by the state or a manifest, no completed `_SUCCESS`, or the last run did not succeed (including a run killed after its first part, with no manifest yet) |
| `Lost` | the prefix holds no manifest of the export, but the state records a successful run of it there (today `RIVET_VERIFY_DELIVERY_ABSENT` in `validate` only) |
| `Complete` | `_SUCCESS` and a success manifest of this export (and window); every part the manifest names is at its recorded size and fingerprint |
| `CompleteGone { parts }` | as `Complete`, but one or more named parts are missing or differ; each carries its recorded range (chunk `start_key`/`end_key`, keyset `file_log.cursor_high`, incremental `cursor_low`/`cursor_high`) |
| `Foreign` | a manifest of another mode (batch beside CDC), or one whose recorded `export_family` is not this export's, sits at the prefix. A manifest written before `export_family` existed records none and is not judged by family: a CDC drain wrote the table, not the export, as its `export_name`, so the name alone would call rivet's own prefix foreign. Another split window is judged in step 2 with the split caller |
| `Unreadable` | `head`, listing or manifest read failed; says which |
| `NotInspectable` | a streaming destination with no prefix (the gate is skipped today and stays skipped) |

`Unreadable` is never mapped to `Absent` or to "state only". The verdict also carries the objects no manifest names (today's quarantine set), so M9 keeps one source.

`resume_decisions::build_resume_plan` stays as the per-part layer: it is derived from the verdict's part checks (`reconcile_manifest_against_listing`), not a second listing.

What a part's range can be named from differs by mode, and is partly not recorded:

| Mode | Range of one part | Read today by the resume path |
|---|---|---|
| range `chunked` | `chunk_task.start_key` / `end_key` | yes |
| keyset, sequential | `file_log.cursor_high` per page; the low bound is the previous page's high | no: `list_files_for_run` (`src/state/file_log.rs:133`) does not select `cursor_high` |
| keyset, parallel | not written (no per-page `cursor_high`) | n/a |
| `incremental` | only the run's `cursor_low` / `cursor_high` in the manifest | n/a |

So `CompleteGone` names a part's range for range `chunked` and sequential keyset (a read change, no schema change), and for parallel keyset and `incremental` names the run's range and says the part's range is not recorded. Recording it for those two would be a state write change and belongs to #1364 with owner review, not to this seam. Re-extraction of a range was left to #1364 and is on main since 0.36 (*Amendment 2027-01-01*).

Placement: a new decision-layer module `crates/rivet-pipeline/src/pipeline/prefix_verdict.rs` (Planning layer, ADR-0003: the listing is read by the caller and passed in, so the classification is pure and unit-testable). No new dependency, no SQL parsing.

### D2 - One table: verdict x mode class -> action

Mode classes (an export belongs to exactly one):

| Class | Modes |
|---|---|
| S snapshot | `full`, `time_window`, MongoDB `full` without `resume: true` |
| P checkpointed paging | range `chunked` with `chunk_checkpoint`; `keyset` with `chunk_checkpoint` |
| N no-checkpoint paging | range `chunked` or `keyset` without the checkpoint |
| C cursor | `incremental`, `keyset_incremental`, MongoDB `full` with `resume: true` (owner decision 7) |
| D CDC | every `cdc` source |
| U split unit | one unit of `--split` (class of its own export, window pinned) |

Actions: **Run** (a plain run), **Continue** (skip what is present, redo what is missing), **Delta** (run to deliver rows past the cursor), **Skip** (nothing to do, say so), **Refuse(code)** (exit 5, except `CLI_OPTION_UNSUPPORTED`, exit 1, and `DEST_PREFIX_UNLISTABLE`, exit 2 when its cause is transient and 1 otherwise).

| Verdict | S | P | N | C | D | U |
|---|---|---|---|---|---|---|
| `Absent` | Run | Run | Refuse (R1) | Run | Run | Run |
| `Untracked` | Run + warning (today's rerun warning) | Run, quarantine untracked | Refuse (R1) | Run + warning | Run + warning | Run + warning |
| `Partial` | Run (nothing to continue from) | Continue | Refuse (R1) | Continue the interrupted run | Continue from the checkpoint | Continue |
| `Complete` | Skip | Refuse `DEST_ALREADY_COMPLETE` unless `--force` | Refuse (R1) | Delta | Delta | Skip |
| `CompleteGone` | Restore (*Amendment 2027-01-01*), else refuse `DEST_COMMITTED_PART_GONE`, parts and ranges named | same | Refuse (R1) | Restore, then Delta, for a part of any due run (*Amendment 2027-01-01*), else refuse `DEST_COMMITTED_PART_GONE` | Delta: CDC parts are consumer-owned, so a gone part does not stop the stream | Refuse `DEST_COMMITTED_PART_GONE`, remedy `apply ... --split` without `--resume` |
| `Lost` | Refuse `DEST_COMMITTED_PART_GONE` (the delivery is gone; `validate` reports it as `RIVET_VERIFY_DELIVERY_ABSENT`) | same | Refuse (R1) | Restore, then Delta (*Amendment 2027-01-01*) | same as S | same as S |
| `Foreign` | Refuse: `DEST_PREFIX_MODE_MISMATCH` for a manifest of the other mode, `DEST_PREFIX_FOREIGN_EXPORT` for one of another export or window (owner decision 6) | same | same | same | same | same |
| `Unreadable` | Refuse `DEST_PREFIX_UNLISTABLE` | same | same | same | same | same |
| `NotInspectable` | Run | Run | Refuse (R1) | Run | Run | Run |

Rules that make the table total:

- **R1 - `--resume` without a checkpoint is refused, everywhere.** A run that cannot resume has nothing for the flag to do; accepting it (keyset: exit 0 plus WARN) reads as success. The refusal is the existing `RIVET_CLI_OPTION_UNSUPPORTED`. It names both ways out: run without `--resume` (a full pass), or enable `chunk_checkpoint` (or `keyset_incremental`) so that a later run can resume. Example: `export 'orders': --resume has nothing to continue: this export keeps no checkpoint. Run \`rivet run -c <cfg> --export orders\` without --resume for a full pass, or set chunk_checkpoint: true so a later run can resume.` (Owner decision 1.)
- **R2 - One run, one verdict.** The verdict is computed once per export per run, before the first write, and passed down. The runner does not re-list for the gate.
- **R3 - `Skip` is a verdict, not a marker.** `needs_run` and `split::skip_completed` skip an export or unit only on `Complete`; `_SUCCESS` or a manifest copy alone is never enough (this is the principle of #1347, stated once).
- **R4 - A refusal names its evidence.** Verdict, the parts and ranges that decided it, and a remedy that exists in the CLI tree (ADR-0040 I4).
- **R5 - `--force`** keeps its meaning: it overrides `Complete` for class P (a run beside the old parts, as today) and nothing else. It never overrides `CompleteGone`, `Foreign`, `Unreadable`.
- **R6 - A refusal never calls a prefix "complete" unless the verdict is `Complete`.** The behaviour matrix counts 56 refusals that say "complete" over a prefix with rows missing; their text is generated from the verdict name.
- **R7 - `apply <plan-file> --resume`** keeps ignoring the flag (sealed plan); the log line stays.

`validate` is not a `--resume` entry, but it reads the prefix. It calls the same function and reports the same verdict. `Absent` and `Untracked` stay `legacy_run`, exit 0 (compatibility with pre-manifest prefixes, `docs/reference/cli.md`); `CompleteGone`, `Foreign` and `Lost` fail as they do today. One case changes (owner decision 5): a run killed after its first part leaves parts and no manifest, which `validate --depth full` passes today as `legacy_run`, exit 0 (pinned by a test in `validate_cmd.rs`, documented in `cli.md`). The verdict calls it `Partial` when the state records the run, and `validate` then fails, naming the run and the command that finishes it. A change to the table reaches `validate` by construction, because the check is one code path.

### D3 - Tests are generated from the table

The table is data (`verdict x class -> action`) read by the code and by the test: a live matrix cell per (mode class x verdict x entry point), graded by the full cycle of the built binary, the destination read back by a second client (DuckDB for local and cloud parquet), and, for classes C and D, the source counted by its own client. Per ADR-0040 D2 a new mode class or verdict is a `NOT_GRADED` row until a cell grades it. The per-engine axis exists because the cursor, keyset and CDC legs differ by engine; the destination-only rows (S, `Unreadable`, `CompleteGone` for P) are one cell per engine anyway, because a defect seen on one engine is treated as a class.

### D4 - Order of work after acceptance

1. `PrefixVerdict` and the table as data, with unit tests; no caller changes yet (half a day to one day).
2. Callers move one at a time: `needs_run` and the gate (the behaviour #1347 wants), the chunked and keyset resume preambles, `split`, `validate` (1 to 2 days with the rest of the implementation).
3. Live cells per engine, then a re-run of the behaviour matrix (1 to 2 days).

Each step is one PR, with the defect RED on `main` first.

---

## Amendment 2027-01-01: a gone part is read again (#1364)

`CompleteGone` of classes S, P and C asks for **Restore**: the unit the part belongs to (the chunk, the keyset page, or the whole run where only the run's bounds are recorded) is read again as the source holds it now, its parts replace the old ones in that run's manifest, and a class C export then delivers its delta. The code is `restore.rs`. Where no record names the rows, the refusal of the table stands. Order of the writes: new parts, the old parts of the unit to `_quarantine/`, the manifest under the run lease, then the state; a stop between any two leaves a part the next `--resume` finds gone and reads again under the same names. `finished_at` of the run does not change, so the order of runs does not either.

Owner decision 2 (earlier runs' parts are not checked) is replaced by the owner's rule of 2027-01-01: `--resume` reads what is missing, whichever run delivered it. For class C the runs to look for are the **due** runs, `History::due_runs()` in `crates/rivet-state/src/state/due_runs.rs`: successful runs that logged a part, were not taken by `rivet load`, and lie between the newest run and the last one that read from the first key, each run starting where the one before it ended. A run keeps that range on its metrics row before it is closed, so a process that dies right after its cursor is stored hides no run before it; a run an earlier release left without a range is unknown, not read from the first key, and takes the keys of its neighbours. A break in that chain ends the walk, so an old state or a cursor moved by hand never asks for rows nobody expects. The state's part log is compared with the one listing of the prefix; a run's manifest is read only when a file or that manifest is missing, so a whole prefix costs no extra read. A run no manifest names is told by the state alone and its manifest is written again. `Lost` of class C is therefore Restore too, or Delta when `rivet load` took every run.

The price, accepted with the rule: a consumer that takes the files of a cursor export away by itself and always runs with `--resume` gets those rows again. Files removed by `cleanup_source` belong to loaded runs and are not due.

Where the destination is written with `{date}`, each earlier day's folder a due run delivered to gets its own verdict, and its runs are restored into it. A due run at any other destination is not looked for.

The stored cursor is held to the destination's `manifest.json` after the restore, not before it. Where that file is of an older run of the export, as in a bucket set back to an older version, the restored run's manifest takes its place.

Before it is published, a restored delivery is graded as the run that delivered it was: the `quality:` rules, and `--reconcile` where the run ends with the restore. One that does not pass keeps nothing that was read again.

`validate` asks the same `due_runs()` at `--depth sample` and above (`due_delivery.rs`), for batch exports, for each table of a change stream and for its baselines: a gone or altered file of any due run fails, and the way out it prints (`LoadMode::delivers_again`, which `rivet load` prints too) is the Restore above, a plain run, or a new baseline. So a consumer that takes files away by itself is told of it by `validate` too, unless `rivet load` loaded them. The folders of earlier `{date}` days are graded too, and a part of an earlier run is read again only where the store's MD5 or its change time does not prove it unchanged. `validate` opens the state as a reader (`reading.rs`): one of an older release is asked through a copy and never upgraded.

---

## State on main (2026-12-26, `5ad186a9`)

| Part | State | Where, or what is left |
|---|---|---|
| D1 verdict, D2 table with R1 and R5 | done | `prefix_verdict.rs` (`PrefixVerdict`, `resume_action`); the unit test `the_resume_table_is_the_adrs` holds every cell of the table |
| D4 step 2: `run --resume`, `apply --resume`, `apply --pool --resume` of batch exports | done | `prefix_gate.rs`, `check_success_gate_for_resume` and `needs_run` in `finalize.rs` |
| D4 step 2: chunked and keyset preambles | open | the gate refuses before them, but they list the prefix a second time (`docs/seams.yaml`, seam `prefix-verdict`) |
| D4 step 2: `validate` of a prefix with no manifest (batch exports and CDC baselines) | done | `unmanifested_verdict` in `prefix_gate.rs` asks `inspect_without_manifest` with the newest run recorded at that destination |
| D4 step 2: `split`, the rest of `validate`, CDC | open | each still reads the prefix itself; CDC keeps its own checkpoint and guards |
| Owner decisions 1, 2, 3, 6, 7 | done | 6 and 7 read in the code, 1 to 3 run, below |
| Owner decision 5 (`validate` after a run killed after its first part) | done (batch exports, CDC baselines, `--split` units) | exit 3 `RIVET_VERIFY_DELIVERY_UNFINISHED`, naming the run (owner, 2026-12-29: exit 3) |
| Owner decision 8 (a plain run of a cursor export checks the last run's parts) | **open** | the plain run exits 0 and delivers the delta; the removed part is not named |
| D3 live cells generated from the table, D4 step 3 matrix re-run | open | no generator reads the table |

Run on PostgreSQL 16 with a local parquet destination, 100 rows:

| Export | `--resume` after a finished run | `--resume` with a part of the last run removed | plain run with that part removed |
|---|---|---|---|
| `full` | exit 5 `DEST_ALREADY_COMPLETE` (`apply --resume`: skipped, exit 0) | exit 5 `DEST_COMMITTED_PART_GONE` | exit 0, a full pass |
| `incremental` | exit 0, the delta | exit 5 `DEST_COMMITTED_PART_GONE` | exit 0, the delta only |
| range or keyset with `chunk_checkpoint` | exit 5 `DEST_ALREADY_COMPLETE` | exit 5 `DEST_COMMITTED_PART_GONE` | exit 0, a full pass |
| range or keyset without it | exit 1 `CLI_OPTION_UNSUPPORTED` | exit 1 `CLI_OPTION_UNSUPPORTED` | exit 0, a full pass |

A listing the file system refuses: exit 1 `DEST_PREFIX_UNLISTABLE`. `validate` with the part removed: exit 3 in all six. The other engines and cloud destinations were not run for this table.

---

## Owner decisions (2026-12-04)

Decisions 1 to 6 were taken as recommended. Decisions 7 and 8 were taken later the same day.

| # | Question | Decision |
|---|---|---|
| 1 | `--resume` with no checkpoint: today range refuses (exit 1) and keyset exits 0 with a WARN. | **Refuse everywhere (R1).** It removes the 9 undecided matrix cells and the one place `--resume` can look like success. Behaviour change for a keyset user who passes `--resume` out of habit: they get a refusal naming the plain command. |
| 2 | Class C (and CDC parts): is a removed delivered part a refusal? #1347 says no ("those files belong to the consumer, and `manifest.json` names only the last run"); #1359 and the matrix say rows are lost. | **Check the parts the current `manifest.json` names (the last run), refuse `CompleteGone`; do not look at earlier runs' parts.** (Replaced, *Amendment 2027-01-01*.) The cursor has moved past those rows, so a missing part of the last run is lost data; parts of older runs may be legitimately consumed (loaded, then deleted) and stay unchecked. This leaves part of #1359 open (an older run's removed part), by decision, to be said in its comment. |
| 3 | `Unreadable` prefix: today chunked goes on with state only (logged "not fatal"). | **Refuse** (`DEST_PREFIX_UNLISTABLE`), as split does. A resume that cannot see the destination is how a resume silently gaps. Behaviour change: a flaky listing now fails the run instead of resuming on state. |
| 4 | Order against open PR #1347, which fixes the same seams instance by instance; its own shape (removed-part guard only, or build id plus state v40, or nothing) is still your choice there. | If #1347 goes ahead as the removed-part guard: **land the seam first and rebase #1347 onto it** (its tests become table cells). If #1347 lands first, the seam replaces its three call sites. The first avoids two rewrites of `needs_run`; the second ships the fix sooner. I recommend the first. |
| 5 | A run killed after its first part: `validate --depth full` exits 0 as `legacy_run`. | **Refuse** when the state records the run (`Partial`): the parts are not a dataset. A prefix the state knows nothing about stays `legacy_run`, exit 0. The refusal names the run and the command that finishes it (R4), for example `the run '<run_id>' stopped after 1 part; run \`rivet run -c <cfg> --export <name>\` again (with --resume when the export keeps a checkpoint)`. `validate` itself never re-runs: it writes nothing. Behaviour change for `validate`, with a `changelog.d` fragment. |
| 6 | `Foreign` for a manifest of another export or window: no code exists (found while coding D4 step 1). | **Add `RIVET_DEST_PREFIX_FOREIGN_EXPORT`** (refusal, exit 5) in step 2, when a caller first emits it, with its `errors.md` row and a refusal cell. |
| 7 | MongoDB `full` with `resume: true` and `page_size`: the plan (`continued_key`, `src/plan/build.rs:396`) and the load treat it as a delta; this ADR and #1347 called it a snapshot. | **Class C (cursor): a delta.** A clean rerun reads past the stored `_id` and delivers only the new documents, as `tests/live/live_mongo.rs:364` already pins; re-reading the whole collection is what `resume: true` exists to avoid. `ModeClass::of` derives it from the plan, so every reader agrees, and a manifest of such a run must not claim to hold the whole collection. |
| 8 | A plain run of a class C export (no `--resume`): does it check the prefix before the cursor advances? (#1359, #1362) | **Yes, by the last run's parts only.** One HEAD per part the current `manifest.json` names (a `stat` on local, nothing on stdout), never a listing of the prefix, so the cost does not grow with the export's history. A missing part is `CompleteGone`: refuse `DEST_COMMITTED_PART_GONE` with the part and its range, and print the re-extraction remedy. The PR states the added reads per destination kind. |

---

## Compatibility and rollback

- **State and config:** no schema change, no new key. A state database or config of the previous release runs unchanged; an older binary reads what a newer one wrote, because nothing persisted is added by this ADR. (#1347's schema v40 `split_apply` is its own change and is independent of the seam.)
- **Exit codes:** every refusal uses an existing code with its existing exit code (`DEST_ALREADY_COMPLETE`, `DEST_COMMITTED_PART_GONE`, `DEST_PREFIX_UNLISTABLE`, `DEST_PREFIX_MODE_MISMATCH`, `CLI_OPTION_UNSUPPORTED`), except one new refusal code, `RIVET_DEST_PREFIX_FOREIGN_EXPORT` (exit 5, owner decision 6). A `Lost` delivery under `--resume` carries `DEST_COMMITTED_PART_GONE`: `RIVET_VERIFY_DELIVERY_ABSENT` is a `validate` verdict, not an error code of `run`. New situations that now refuse (owner decisions 1, 2, 3 and 5) were exit 0 or "not fatal" before; each needs a `changelog.d` fragment with its remedy.
- **Rollback:** revert the PR; no data written by the seam needs undoing.
- **Out of scope:** re-extracting a removed range (#1364 item 2), `rivet load` and `compact` restarts, any CDC checkpoint format.

## Alternatives rejected

- **Fix each entry point where it is (the #1347 shape).** Closes the instance, and the matrix already shows the class returning: eight places decide and each fix touches one.
- **Make `_SUCCESS` carry the verdict** (write part checks into the marker). A marker is written once and read later; a removal happens after it, so it cannot say a part is still there.
- **Always verify every part of every run in the state `file_log`.** Ruled out by owner decision 2: consumers delete delivered files by design. Since the *Amendment 2027-01-01* the due runs of class C are looked at, against the listing alone.

## Not verified (command to check)

| Claim | Command |
|---|---|
| SQL Server, MySQL, Oracle and MongoDB give the table of *State on main* | the same six exports on each engine |
| Cloud destinations (S3, GCS) return the same verdicts as local | one cell per class on the object-store fixtures; listing semantics differ and were not read for this ADR |
| A bucket that cannot be reached under `apply --pool --resume` is `Unreadable`, not empty | `rivet apply <cfg.yaml> --pool 2 --resume` against a stopped MinIO |
