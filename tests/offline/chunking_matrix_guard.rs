//! Drift-guard for every coverage ledger in `docs/*-matrix.yaml` listed in
//! [`MATRICES`] — not only the chunking one the file is named after.
//!
//! The sparse-key footgun shipped because a whole guard had ZERO engine-level
//! tests and nobody noticed. This guard makes the ledgers self-protecting:
//!
//! 1. Every scenario carries a cell for every column the matrix declares in its
//!    `engines:` list, or declares `varies: none` and carries its one `cell:`.
//! 2. Every cell is EXACTLY one of `test:` / `guarantee:` / `gap:` / `na:`.
//! 3. Every `test:` fn named in the ledger MUST exist in the repo — a renamed or
//!    deleted test can't silently orphan a matrix cell.
//! 4. The number of `gap:` cells MUST NOT exceed the ratchet baseline — you
//!    cannot ADD a gap. Filling a gap (gap → test) lets you lower the baseline;
//!    the ratchet only ever tightens.
//! 5. GENERATIVE column-completeness: a matrix names the enum it is keyed on in
//!    `axis:` and must declare EVERY variant of it — the required set is the enum's
//!    own `ALL`, spelled by its own label, so a new engine/target, or a silently-dropped
//!    column, forces a `test`/`gap`/`na` cell instead of an invisible hole. Guards
//!    1-4 are DESCRIPTIVE (they only check what an author wrote down); this one is
//!    GENERATIVE (product code enumerates what MUST be there) — the coverage-audit
//!    meta-fix that stops the un-enumerated-sibling class at CI.
//! 6. GENERATIVE row-completeness (the sibling of #5 on the OTHER axis): every
//!    `RivetType` variant must map to a `type_*` scenario row in the CDC
//!    type-fidelity matrix — derived from the `RivetType` enum itself. #5 stops a
//!    dropped/missing COLUMN (engine/target); #6 stops a dropped/missing ROW
//!    (type). Together the column AND row axes are product-code-enumerated, so the
//!    per-type-CDC quadrant (findings #2/#3/#4) can no longer grow a silent hole.
//! 7. ORACLE-STRENGTH ratchet: #1-#6 ensure a cell EXISTS and names a real test;
//!    this grades HOW STRONG the oracle is. A `differential` cell (CDC==batch) is a
//!    self-oracle over the SHARED decode — it passes a bug both siblings share (the
//!    class that hid #5/#6/#8, and that the value-checksum Form A also misses). The
//!    ratchet counts the weak (differential/self/un-annotated) `test:` cells per
//!    oracle-tracked matrix and forbids the count from GROWING; upgrading a cell to
//!    an INDEPENDENT oracle (a DuckDB/source-vs-dest re-read, outside rivet's decode
//!    family) lowers the ceiling. So the shared-decode self-oracle debt is visible
//!    and monotonically shrinks toward 0.
//! 8. GENERATIVE runner-column completeness: `docs/runner-coverage-matrix.yaml`
//!    and `docs/durability-ordering-matrix.yaml` are keyed on RUNNERS, and the
//!    declared columns must equal `BatchRunner::ALL` plus `cdc` (ADR-0042 decision
//!    2). Its sibling grades the other half of ADR-0028: the export TAIL has
//!    exactly one caller, which is what lets several rows of that ledger be
//!    runner-agnostic `na` instead of a cell per runner.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};

use rivet::config::load::LoadTargetKind;
use rivet::config::{DestinationType, ExportMode, SourceType};
use rivet::load::LoadMode;
use rivet::pipeline::BatchRunner;
use rivet_core::facade::types::RivetType;
use rivet_core::facade::types::target::ExportTarget;
use serde::Deserialize;

/// The coverage ledgers and each one's admitted-gap ratchet ceiling. LOWER a
/// ceiling every time a gap flips to a test; never raise it (the ratchet only
/// tightens). Both matrices are currently at 0 — every cell is a test or a
/// justified n/a, so any new gap fails CI outright.
///
/// chunking-matrix ratchet history: 18 → 14 (null-keyed ×3 + MSSQL keyset-resume)
/// → 12 (chunk_count ×2) → 7 (chunk_by_days ×3 + keyset-non-usable ×2) → 3
/// (sparse-gappy ×2 + memory_mb-PG + keyset-auto-MSSQL→na) → 1 (small-table-escape
/// ×2→na) → 0 (chunk_count-Mongo→na).
/// Coverage ledgers that this guard does NOT cover, each naming the guard that
/// does. Membership is checked against the file GLOB, and each named guard file
/// must exist — a claim of coverage is not coverage.
///
/// The list used to be implicit: `MATRICES` held 20 of the 25
/// `docs/*matrix*.yaml` files and nothing compared it to what is on disk, so a
/// ledger could sit ungoverned indefinitely and read as governed. One of the
/// five did worse than that — `scenario-artifact-matrix.yaml` was not valid
/// YAML (three keys at column 0 among siblings indented 6) and neither of its
/// two readers noticed, because both scan lines and strip them rather than
/// parsing. Fixed in the same commit; the parse check below is what would have
/// caught it (audit 2026-08-17).
const EXEMPT: &[(&str, &str)] = &[
    (
        "docs/guarantee-matrix.yaml",
        "tests/offline/guarantee_matrix_guard.rs",
    ),
    (
        "docs/attestation-matrix.yaml",
        "tests/offline/attestation_matrix_guard.rs",
    ),
    (
        "docs/cdc-axis-matrix.yaml",
        "tests/offline/cdc_axis_matrix_guard.rs",
    ),
    // Its dimension is the `rivet cdc` FLAG set, derived from the generated CLI
    // reference rather than from a declared engine list, and its own guard carries
    // the gap ratchet plus a citation-resolves check.
    (
        "docs/cdc-cli-surface-matrix.yaml",
        "tests/offline/cdc_cli_surface_guard.rs",
    ),
    (
        "docs/cdc-evidence-matrix.yaml",
        "tests/offline/cdc_evidence_matrix_guard.rs",
    ),
    (
        "docs/perf-matrix.yaml",
        "tests/offline/perf_matrix_guard.rs",
    ),
    (
        "docs/release-gate-matrix.yaml",
        "tests/offline/release_gate_matrix_guard.rs",
    ),
    (
        "docs/scenario-artifact-matrix.yaml",
        "tests/offline/scenario_artifact_matrix_guard.rs",
    ),
    // Keyed on TextForm, ExportTarget and SourceType, not on scenario cells.
    (
        "docs/type-capability-matrix.yaml",
        "tests/offline/type_capability_matrix_guard.rs",
    ),
];

const MATRICES: &[(&str, usize)] = &[
    // ratchet-pin: matrix-gaps (review 2027-02-01) sum
    // Raised 0 -> 14 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 14 -> 12 (2026-09-26): Oracle init keyset scaffold + chunk_by_days proven live.
    // Lowered 12 -> 11 (2026-09-26): the `dense_chunk_dense` row went with `chunk_dense` (its Oracle gap too).
    // Lowered 11 -> 10 (2026-10-08): the Oracle range crash/resume row cites every_chunked_range_runner_hook_loses_nothing_on_oracle.
    // Lowered 10 -> 0 (2026-10-08): the Oracle arm of the chunking stand (Eng::Or) and the Oracle keyset incremental cells.
    ("docs/chunking-matrix.yaml", 0),
    // Export-STRATEGY flag × engine, verified on GOLDEN fixtures + a distilled
    // GARBAGE profile (anonymized shape of a 200+-table field DB). Two layers:
    // the offline scaffold_strategy oracle (all shapes) + the live chunking_stand
    // (representative subset). Engine-specific garbage failure modes (unsigned
    // cursor = MySQL, regclass-throw = PG, STRING_AGG cap = MSSQL) are one test
    // + justified n/a. 0 gaps — every cell is a test or a justified n/a.
    // Raised 0 -> 10 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 10 -> 8 (2026-09-26): Oracle wide-table introspection + time_window proven live.
    // Lowered 8 -> 0 (2026-10-08): the Oracle stand cells, the distilled-catalog init cell and the CURRENT_SCHEMA cell.
    ("docs/cli-flag-matrix.yaml", 0),
    // Destination-backend correctness (local/gcs/s3/azure × scenario): the dogfood
    // cloud findings (prefix normalization B, --validate-is-advisory A) + the
    // emulator round-trip + cross-backend parity.
    //
    // Lowered 1 -> 0 (2026-08-18): the azurite full-round-trip is written
    // (`stand_dest_azure_{mysql,postgres}`), reading CONTENT back through the same
    // `azure_parquet_total_rows` the multipart test uses rather than a second
    // per-backend definition of delivered.
    ("docs/destination-matrix.yaml", 0),
    // Raised 0 -> 2 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 2 -> 1 (2026-09-26): Oracle time_window proven live.
    // Lowered 1 -> 0 (2026-10-08): settle on Oracle through SqlEngine::Oracle.
    ("docs/behaviour-matrix.yaml", 0),
    // Raised 0 -> 1 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 1 -> 0 (2026-10-08): the Oracle collection column is refused, na.
    ("docs/type-fidelity-matrix.yaml", 0),
    // Cross config × db: 15 honest holes on the non-PG engines (cloud dests, codec
    // parity, csv, tuning profile) — visible + un-growable; fill by writing the test.
    // Raised 0 -> 7 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 7 -> 5 (2026-09-26): Oracle --reconcile + parallel: N proven live.
    // Lowered 5 -> 0 (2026-10-08): Oracle fake-GCS, MinIO, CSV, codec and Oracle-vs-MySQL parity cells.
    ("docs/cross-config-matrix.yaml", 0),
    // CDC — the most engine-divergent surface (12 scenarios × 4 engines). Complements
    // tests/cdc_conformance_gate.rs. The 5 holes it surfaced (schema-drift on PG +
    // MSSQL, until_current-terminates-under-load on the three SQL engines) are now
    // filled — every cell is a test or a justified n/a.
    // Raised 0 -> 21 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 20 -> 5 (2026-09-29): Oracle CDC shipped (#324); its live tests fill the cells.
    // Raised 5 -> 6 (2026-10-02): the new failover row's Oracle cell is an honest gap (no Data
    // Guard stand), recorded rather than left out of the matrix.
    // Lowered 6 -> 2 (2026-10-08): Oracle column-add, two-table and open-bound two-run cells; the two Data Guard rows stay (the stand's v$option reports the Data Guard options FALSE).
    // Raised 2 -> 3 (2026-11-19, #713): the Oracle cell of the hidden-columns-only update row is an honest gap until a live cell grades it; closes when that cell lands.
    ("docs/cdc-matrix.yaml", 3),
    // Resilience / crash-recovery (BATCH + cross-cutting). Both Mongo holes closed:
    // batch-clobber filled with a live test; crash-after-source-read is na on the Mongo keyset runner
    // and a live cell on its single runner.
    // Raised 0 -> 10 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 10 -> 5 (2026-10-08): five Oracle crash rows cite the every_*_runner_hook_loses_nothing_on_oracle cells that already crash at their hooks.
    // Lowered 5 -> 0 (2026-10-08): Oracle clean-state, rapid-run and keyset two-run cells; assert_no_loss now requires each declared row once.
    // Raised 0 -> 3 (2026-11-06): mid-row cut retry unproven on mssql/mongo/oracle; closed by a live cut cell per engine (0.33.1).
    ("docs/resilience-matrix.yaml", 3),
    // Warehouse-load — the resolver + Parquet→warehouse-AUTOLOAD axis, keyed on the 4
    // ExportTarget variants, not source engines. Caught + fixed 3 resolver bugs
    // (SF/DuckDB/CH decimal ceilings). 0 gaps on THAT axis; most cells are offline
    // resolver tests, and `rivet load` (declared schema) is not graded here.
    ("docs/warehouse-load-matrix.yaml", 0),
    // Fail-loud / error-surface — the inverse of silent corruption: every
    // unrecoverable degradation fails LOUD, not silently. Cross-references the CDC
    // conformance gate + chunking/resilience/warehouse ledgers for the unified view.
    // Raised 0 -> 5 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 5 -> 4 (2026-09-29): Oracle CDC vanished-anchor proven live.
    // Lowered 4 -> 3 (2026-09-29): Oracle CDC refuses a captured-table TRUNCATE.
    // Lowered 3 -> 0 (2026-10-08): Oracle view-under-CDC, sparse-guard and unusable-key cells.
    // Raised 0 -> 2 (2026-11-06): the MySQL and SQL Server cells of ca_file_is_the_only_trust_anchor, open defect #789, closed by a driver patch.
    // Lowered 2 -> 0 (2026-11-06): both cells now run, the MySQL and SQL Server drivers are patched to a sole anchor.
    ("docs/fail-loud-matrix.yaml", 0),
    // Load-mode write contracts — keyed on the 3 LoadMode variants (full /
    // incremental / cdc), not source engines. Codifies the 4 data bugs found in
    // the load layer (incremental+cleanup loss, full duplicate snapshots, full
    // ledger-skip defeating self-heal, failed-load ledger loss). 0 gaps: the last
    // one (no committed live incremental cell) is filled by incremental_dedup_mysql
    // — a live run_incremental harness cell (no-loss + cursor dedup + staging wiped).
    ("docs/load-mode-matrix.yaml", 0),
    // Fuzz coverage — the untrusted-input PARSE surface Rivet owns, per engine.
    // `test:` cells name a cargo-fuzz target (`rivet::fuzz` entry fn in src/fuzz.rs,
    // run nightly by fuzz.yml); the many `na:` cells prove structural immunity
    // (binary protocol decoded by the driver crate, panic-safe field access, or
    // write-only). 0 gaps: the surface Rivet parses is fully covered.
    // Raised 0 -> 3 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 3 -> 1 (2026-09-29): Oracle checkpoint + spill cells are structurally `na`.
    // Raised 1 -> 2 (2026-11-04): the MySQL binlog TIME decoder is the patched mysql_common fork, with no fuzz target yet; closes with the fork decoder driven by the fuzz crate.
    ("docs/fuzz-matrix.yaml", 2),
    // URL & credential safety — the userinfo encode/decode/redact class that
    // regressed THREE times (round-1 MSSQL round-trip, round-3 redact_pg_url, and
    // the general log redactor), each invisible to point tests. `test:` cells are
    // round-trip + data-driven redaction sweeps; `na:` cells are driver-owned
    // parses or state-URL seams that don't exist per engine. 0 gaps.
    // Raised 0 -> 3 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 3 -> 0 (2026-10-08): oracle:// in the redaction sweep and a fields -> URL -> parse round-trip.
    ("docs/url-safety-matrix.yaml", 0),
    // Durability ordering — the destination manifest is durable BEFORE the delivery
    // position advances, and the manifest/_SUCCESS pair stays consistent. This class
    // regressed twice (round-2 #11/#12) and escaped resilience/cdc because their
    // crash cells asserted via a parquet GLOB, masking the manifest-orphan class;
    // every `test:` here asserts MANIFEST-DRIVEN (the loader's view). 0 gaps.
    ("docs/durability-ordering-matrix.yaml", 0),
    // Config-validation — the accept-but-break class (round-2 #14/#15/#16/#17/#5/#6):
    // a config that passed validation but silently degraded / died at run. Each
    // scenario asserts the combo is rejected at CONFIG-LOAD (check == run) AND a
    // legit form is not false-rejected. 0 gaps.
    ("docs/config-validation-matrix.yaml", 0),
    // CLI-surface — CROSS-COMMAND contracts keyed on the state-inspect COMMAND
    // (not engine/target). The 0.21.2 dogfood found the "wired into only some
    // commands" class (typo'd -e accepted silently on files/chunks/progression
    // while metrics/journal/reset rejected it). Makes each contract × command a
    // cell so a NEW inspect command that skips it goes red, not silent. 0 gaps.
    ("docs/cli-surface-matrix.yaml", 0),
    // CSV writer-fidelity — the TEXT-writer class round-7 opened: the CSV writer has
    // its own value rendering AND escaping that Parquet's binary path never exercises,
    // and two silent losses lived there (pre-1970 timestamp → empty cell; un-escaped
    // header split off the data). Columns split silent-value-loss vs escape-corruption;
    // the value cells assert against an INDEPENDENT oracle (hard-coded string / DuckDB
    // re-read), not the writer's own rendering (the self-oracle that hid the bug). 0 gaps.
    ("docs/csv-fidelity-matrix.yaml", 0),
    // Source conformance — every `Source` method called directly on a live source, one
    // test body for the SQL engines. A mutation sweep left 101 whole-body stubs of
    // these methods alive in all five engines: nothing called them but the CLI. 1 gap (2026-12-13): SQL Server query_scalar_within, closes with its cancel fix.
    ("docs/source-conformance-matrix.yaml", 1),
    // Runner-coverage — every PER-EXPORT feature applied on EVERY runner (single /
    // chunked / keyset / mongo_parallel), not just single. Round-8 proved the class:
    // keyset + parallel-Mongo silently dropped the on_schema_drift gate (exit 0 on
    // drift) because it lived only in single/chunked. Building this ledger surfaced a
    // bigger hole — value-checksum Form B was ABSENT on all three large-table runners.
    // Round-9 THREADED Form B through every runner (run-wide XOR harvest via the shared
    // commit::{accumulate,harvest}_column_checksums seam), each with a live test that
    // asserts the manifest records it AND `rivet validate` re-reads + matches (6 → 3).
    // The last 3 then closed: a chunked-range + a parallel-Mongo drift live test, a
    // parallel-Mongo clobber live test, and mongo schema_drift reclassified `na` (a
    // Mongo Arrow schema is a fixed {_id, document, meta} shape — the verbatim-blob
    // document column cannot structurally drift).
    //
    // 0 → 2 on 2026-08-16, and this is the ONE direction the ratchet may move up: the
    // `chunked` column was SPLIT into `chunked` (chunked/exec.rs) + `chunked_checkpoint`
    // (sequential_checkpoint.rs + parallel_checkpoint.rs), the two runner families
    // job.rs dispatches on `is_resumable()`. Nothing regressed; two admissions that
    // already existed in PROSE became cells a guard can read. The allowance is for
    // EXACTLY these two, and no others:
    //   1. adaptive_concurrency_governor × chunked_checkpoint — the checkpoint runner's
    //      END-TO-END shed has only an ad-hoc live run; the wiring + pool-shed mechanism
    //      are proven offline. Was a paragraph in the cell's own `what` that said
    //      "OPEN … not a committed test" next to a `test:` cell. Fill = a checkpoint
    //      twin of governor_backs_off_under_concurrent_write_pressure.
    // FILLED 2026-08-16 (2 → 1): failed_chunk_fails_the_run × chunked. Plain
    // chunked_PARALLEL bails on collected worker errors AFTER the loop (exec.rs), the
    // end-of-loop guard shape no PANIC test can reach, and it was not merely untested
    // but UNTESTABLE — maybe_error_at_index("chunk_export", …) was wired into the two
    // checkpoint runners and keyset/mongo, never into exec.rs. Wiring the hook there
    // (the returning error a panic can never be) let the checkpoint-less twin
    // `a_failed_chunk_must_fail_the_plain_parallel_run_not_ship_a_short_export` go RED
    // against the removed guard: 100 of 150 rows shipped with `status: success`, exit 0.
    // Unlike the checkpoint twin (RED only with BOTH guards off) this is a single-guard
    // RED — the plain runner keeps no chunk_task ledger, so that one bail is all there is.
    //
    // Lowered 1 -> 0 (2026-08-18): the last admitted gap — the parallel checkpoint
    // runner's END-TO-END governor shed, which two offline proofs could not reach —
    // was filled by `checkpoint_governor_backs_off_under_concurrent_write_pressure`.
    // At 0 this ledger admits nothing: any new gap cell fails here immediately.
    //
    // Raised 0 -> 5 (2026-09-20), honestly: `partition_budget_footer_note` — the note
    // the loader bounds a part by is written where the writer CLOSES, and every runner
    // closes its last part itself (`ExportSink::finish_writer`; a bare `finish()` shipped
    // the final part of every export unnoted, bughunt round 4). The sink unit test
    // proves the method; no test yet reads the footers of the parts each runner ships.
    // Lower a cell the moment a per-runner readback exists.
    // Raised 5 -> 8 (2026-09-26): the new `cdc` column (the CDC drain is a commit
    // loop the derivation now finds) brought three honest gaps — open_forensics,
    // source_harm_and_diagnosis, partition_budget_footer_note — none of them wired
    // on the drain.
    // Lowered 8 -> 6 the same day: open_forensics + source_harm_and_diagnosis on
    // cdc closed (HarmBracket shared with the batch tail; RED-proven live).
    // Lowered 6 -> 1: partition_budget_footer_note proven per batch runner by a
    // footer readback (which found the chunked runners' bare take+finish); only the
    // cdc cell remains.
    // Lowered 1 -> 0: the CDC drain cuts a flush at the partition budget under
    // log_view and notes every part (live on MySQL, PostgreSQL, SQL Server).
    // Raised 0 -> 1 (2026-10-15): worker_failure_keeps_its_class on chunked_checkpoint; the
    // checkpointed runners turn a chunk's coded stop into the incomplete-run refusal, a
    // separate defect from FanIn's (one defect, one PR).
    // Lowered 1 -> 0 (2026-10-16): both checkpoint runners keep each chunk's failure typed and end through
    // incomplete_run_check; a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume_* on four engines.
    ("docs/runner-coverage-matrix.yaml", 0),
    // Mode transitions (ADR-0033). 3 gaps: MT6, pre-v26 incremental cursors carry no identity.
    // Raised 0 -> 14 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Raised 14 -> 17 (2026-10-07): three Oracle cells of the range-chunk rows. Range chunking refuses
    // the Rig table's NUMBER(19) key on Oracle, and the shared-name row also needs a second database
    // (the stand has one Oracle service; another schema is the same source key).
    // Raised 17 -> 26 (2026-10-07): three open-defect rows (P-18, P-22, an edited query filter) are
    // pinned on PostgreSQL only; their MySQL, SQL Server and Oracle cells are gaps.
    // Lowered 26 -> 0 (2026-10-08): Oracle cells through the shared generators, the three open-defect rows on every SQL engine, the shared-name range cell on the second Oracle instance.
    ("docs/mode-transition-matrix.yaml", 0),
    // Operator contract: the 2026-10-07 CLI sweep by hand, one row per finding, each cell
    // asserting the correct behaviour (open defects acknowledged in known_red.py).
    // Lowered 46 -> 4 (round two): the four that stay are the Oracle and MongoDB cells of the two
    // "retained changes gone past the checkpoint" rows; the stand cannot lose an archived redo log
    // or oplog for one cell without a SYSDBA handle or a dedicated replica set.
    // Lowered 4 -> 2 (2026-10-08): the MongoDB oplog-gone cells on a throwaway replica set; the Oracle pair was attempted and stays.
    // Raised 2 -> 3 (2026-11-06): the MongoDB first-CDC-run refusal after its anchor has no reachable trigger; closes when one exists.
    ("docs/operator-contract-matrix.yaml", 3),
    // Sabotage: every `refusal` code of the registry walked out of (refuse, again, each named remedy,
    // one wrong remedy) and damage to what a run reads about itself. Born at 78 (2026-10-08): 62 are
    // refusal codes other cells assert but nobody walks (the CDC, load and legacy-state codes), 9 are
    // the Oracle cells of open-defect rows (no stand that runs `open_defect_` cells had Oracle), 5 the
    // keyset_range row, 2 MongoDB cells.
    // Raised 78 -> 93 (2026-10-08): the resource-taken-away and two-processes row families and the
    // `--resume` twins of the wrong-data rows. 9 refusal gaps closed (RUN_IN_PROGRESS and
    // CHUNK_CHECKPOINT_GONE are walked); 24 new: 10 CDC cells (a stream's session killed, a second
    // run beside it: a bounded stream ends before it can be met), 9 Oracle cells of the new
    // open-defect rows, the MongoDB and Oracle cells of the revoke row, the MongoDB cell of the
    // validate row, the load-beside-a-run row, and two runs that name one part in one millisecond.
    // Raised 93 -> 103 (2026-10-08): the kill and config-edit row families. 7 Oracle cells of their
    // open-defect rows (a resume after the source grew, an edited destination path or format), and
    // a kill inside `state reset` and inside `repair` (no named point) and a destination moved to
    // another store (the cell's reader of declared ids is local).
    // 103 -> 127 (2026-10-08): the signal rows (a signal at a parked point, then the next run)
    // arrive with five rows nobody wrote: a CDC stream killed mid-drain (4) and its graceful twin (5),
    // parallel runners (5), the points that are panic points only (5), an SQLite state copied elsewhere (5).
    // Lowered 127 -> 126 (2026-10-08): runs that name one part in one millisecond are a cell on every SQL engine.
    // 126 -> 115 (2026-10-08): the corrupt-checkpoint, truncate and log-gap walks of the operator contract.
    // 115 -> 128 (2026-10-08): the versions, exhaust, ddl, hostile and clock row families add 13 rows nobody
    // wrote: a memory cap (5), a run under a stepped clock (5), an Oracle CLOB past 4000 bytes, the warehouse
    // taken away under a live load, and a signal at `pg_after_snapshot_open`.
    // 128 -> 118 (2026-10-09): the nine rows a resume after the source grew, an edited destination path or
    // format and deleted chunk tasks left open are ordinary cells, Oracle included, and the destination
    // moved to another store has its cell.
    // 2026-10-09, 118 -> 119: `refusal_state_lease_lost`. The refusal answers an event during
    // one load (its lease taken while the process is stalled); a second run meets a busy
    // lease, so `refuses_twice_and_walks_out` cannot produce it twice.
    // 109 -> 96 (2026-10-14; 108 on main by a sibling fix): the table-rejoined walk (one body, four engines: the files-only half of the
    // remedy is the wrong one), and eight cells that named a code no site raises on that engine are `na`
    // (undecodable on PG/SQL Server/Mongo, unrepresentable on Oracle/Mongo, foreign checkpoint on PG/Mongo,
    // truncate on SQL Server).
    // 96 -> 93 (2026-10-14): the Oracle log-gap, foreign-checkpoint and undecodable refusals are walked out of.
    // 93 -> 92 (2026-10-15): the SQL Server log-gap refusal is walked out of (both cells of one body).
    // 92 -> 90 (2026-10-15): the MySQL and SQL Server foreign-checkpoint refusals are walked out of.
    // 90 -> 89 (2026-10-15): the PostgreSQL unsupported-cell refusal is walked out of.
    // 89 -> 87 (2026-10-15): the PostgreSQL and MySQL unrepresentable-value refusals are walked out of (one SqlEngine body).
    // 87 -> 86 (2026-10-15): the MySQL undecodable (nameless backlog) refusal is walked out of.
    // 82 -> 93 (2026-10-15): the eleven load refusals that gained a registry code each get a
    // `refusal_load_*` row; every one is asserted by its code offline, none is walked by a live cell yet.
    // 93 -> 99 (2026-10-15): the six pipeline refusals that gained a registry code each get a
    // `refusal_*` row; every one is asserted by its code offline, none is walked by a live cell yet.
    // 99 -> 100 (2026-10-15): the MongoDB unseekable-`_id` refusal gained a registry code and its
    // `refusal_*` row; asserted by its code offline, not walked by a live cell yet.
    // 100 -> 104 (2026-10-15): the four refusals that gained a registry code in the last batch
    // (init config exists, destination prefix mode mismatch, mixed split generations, load spec
    // missing) each get a `refusal_*` row; asserted by their codes offline, not walked by a live cell yet.
    // 104 -> 103 (2026-10-15): the Oracle cell of corrupt_cursor_moved_forward is written with the fix.
    // 103 -> 104 (2026-10-21): RIVET_INIT_CDC_NAME_TAKEN gets its `refusal_*` row; `rivet init` has no
    // rig to walk it through, so a plain CLI cell walks it and the row stays a gap.
    // 104 -> 105 (2026-11-06): RIVET_INIT_NOTHING_EXPORTABLE gets its `refusal_*` row; init has no rig,
    // so a plain CLI cell walks it on Oracle and the row stays a gap.
    // 105 -> 106 (2026-11-06): the Mongo cell of refusal_init_nothing_exportable is a gap: a gate-refused
    // collection reaches the refusal; init has no rig, so a plain CLI cell walks it.
    // 106 -> 109 (2026-11-06): a CDC init of only gate-refused names is refused on every engine, so the
    // postgres, mysql and mssql cells of refusal_init_nothing_exportable are gaps (offline test only, no plain CLI cell).
    // 109 -> 108 (2026-11-06): the SQL Server cell of refusal_source_value_unrepresentable is written with the nanosecond-override fix.
    // 108 -> 109 (2026-11-11): the Mongo cell of refusal_source_id_types_mixed is a gap: three live cells assert the code and exit class; the walk with its remedies needs a rig cell, closes with typed _id keys (#926).
    // 109 -> 110 (2026-12-09): the PostgreSQL cell of refusal_state_run_lease_lost is a gap: two live cells assert its code, exit 2 and the whole manifest; the walk needs a repeatable cause (a rerun of a snapshot delivers the rows again by design). The other four engines are na: the lease is the state store's, not the source's.
    // 110 -> 109 (2026-12-10): the PostgreSQL cell of refusal_dest_committed_part_gone is graded by resume_over_a_finished_export_with_a_gone_part_is_refused_*, the walk of a finished export a resume refuses.
    // 109 -> 108 (2026-12-18): the SQL Server cell of refusal_state_cdc_table_rejoined is absent, derived from `needs: [cdc_multi_table]`, which the capability seam refuses on SQL Server.
    ("docs/sabotage-matrix.yaml", 108),
    // Pool-split — `apply --pool --split` per (strategy × source engine). Split is a
    // scheduler layer above the runners (each unit runs through chunked/keyset), so its
    // per-engine behaviour (boundary probe, crash-recovery, finding-2 exact-partition
    // resume) is proven on every SQL engine via the Rig stand + a DuckDB manifest oracle;
    // Mongo is `na` (no inline SQL range literal → left whole). 0 gaps.
    // Raised 0 -> 3 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 3 -> 0 (2026-10-08): the three Oracle split stand cells.
    ("docs/pool-split-matrix.yaml", 0),
    // CDC per-type value fidelity — the change-stream sibling of type-fidelity, the
    // axis where findings #2 (MSSQL MONEY>2^53), #3 (MySQL ENUM cross-db) and #4
    // (BIT(64) bit 63) lived: batch correct, CDC/edge sibling not. Workhorse cells
    // cite each engine's ledger-generated *_batch_and_cdc_deliver_every_ledger_row_alike
    // (CDC==batch and both==source via DuckDB); edge scenarios cite the range-specific
    // tests. Row axis is
    // GENERATIVELY complete over RivetType (matrix_cdc_type_rows_cover_every_rivet_type).
    // 0 gaps: every (type × engine) cell is a test or a justified n/a.
    // Raised 0 -> 11 (2026-09-26): the Oracle column's honest gaps (batch-only phase 1).
    // Lowered 11 -> 5 (2026-09-30): the Oracle integer/float/decimal/date-time/text/binary
    // cells are graded independently by oracle_batch_and_cdc_deliver_every_ledger_row_alike.
    // Lowered 5 -> 1 (2026-10-08): four Oracle kinds CDC refuses at open are na.
    // Lowered 1 -> 0 (2026-10-08): the Oracle non-UTC-session cell asserts hard-coded UTC instants.
    // Raised 0 -> 1 (2026-11-22): the PostgreSQL timestamp-as-text cell is a disagreement of batch and stream, an open defect with a ledger entry (#1162).
    ("docs/cdc-type-fidelity-matrix.yaml", 1),
    // Load spec (ADR-0034) — `load.partition` form × granularity × warehouse target. The
    // BigQuery form cells are live (run + load + tables.get per cell); Snowflake cells are
    // SQL-text proofs (no live Snowflake from this stand); duckdb/clickhouse are `na`. 0 gaps.
    ("docs/load-spec-matrix.yaml", 0),
    // The same config three times (whole, unchanged, delta) per mode x warehouse x engine.
    // Lowered 3 -> 0 (2026-10-14): the Oracle CDC-into-a-warehouse cells grade the ADR-0037 refusal by code.
    ("docs/cycle-matrix.yaml", 0),
]; // ratchet-pin: end

#[derive(Deserialize)]
struct Matrix {
    /// The column set — every scenario must carry a cell for each. Declared
    /// per-matrix so a ledger can be keyed on engines (postgres/mysql/…) or on
    /// warehouse targets (duckdb/bigquery/…) with the same guard.
    engines: Vec<String>,
    /// The enum whose `ALL` the columns equal; absent for a ledger listed in `NOT_ENUM_KEYED`.
    #[serde(default)]
    axis: Option<String>,
    scenarios: Vec<Scenario>,
}

/// What a ledger row varies over: its ledger's column axis, or nothing.
#[derive(Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "lowercase")]
enum RowAxis {
    Engine,
    Runner,
    Target,
    None,
}

/// The column label of the one cell a row that varies over nothing carries.
const NO_AXIS: &str = "none";

/// A ledger row: `id`, `what`, what it varies over, and its cells; every other key flattens into `cells`, one per column.
#[derive(Deserialize)]
struct Scenario {
    id: String,
    /// The axis the row varies over; absent is the ledger's own column axis.
    #[serde(default)]
    varies: Option<RowAxis>,
    /// The one cell of a row that varies over nothing.
    #[serde(default)]
    cell: Option<Cell>,
    /// The row's prose. Read by guard #8, which derives the rows whose `na`
    /// cells REST on the ADR-0028 seam from the ledger itself rather than from
    /// a hand-kept list here.
    #[serde(default)]
    what: Option<String>,
    /// Guarantee ids the row's body pins; `guarantee_cells` grades them against the body.
    #[serde(default)]
    #[allow(dead_code)]
    holds: Vec<String>,
    /// Capability ids the row's engine cells derive from; `capability_matrix_guard` grades them against the seam's answers, and a column the seam refuses is absent.
    #[serde(default)]
    needs: Vec<String>,
    /// Cells of the runners an engine column does not name: a `batch_crash_*` row's extra runners.
    #[serde(default)]
    runners: HashMap<String, Cell>,
    /// `flag` or `behaviour` on cli-flag-matrix.yaml; graded by `cli_flag_matrix_guard`.
    #[serde(default, rename = "kind")]
    _kind: Option<String>,
    /// The registered codes of a fail-loud row (`scenario_matrix_guard` grades them), or the one code a `refusal_*` row split by scenario walks.
    #[serde(default)]
    code: Option<serde_yaml_ng::Value>,
    /// The row whose cells grade this row's columns that hold no cell, `<matrix>#<row id>`; `dev/pytools/contract_cells.py` resolves it.
    #[serde(default, rename = "cites")]
    _cites: Option<String>,
    /// The body a row's engine cells call; `dev/pytools/contract_cells.py` generates them.
    #[serde(default, rename = "body")]
    _body: Option<String>,
    /// The state backend a body row runs on; `dev/pytools/contract_cells.py` names it in the cells' ignore reason.
    #[serde(default, rename = "state")]
    _state: Option<String>,
    /// The fixed args a row's body call takes after the engine; `dev/pytools/contract_cells.py` types and renders them.
    #[serde(default, rename = "args")]
    _args: Option<serde::de::IgnoredAny>,
    #[serde(flatten)]
    cells: HashMap<String, Cell>,
}

#[derive(Deserialize)]
struct Cell {
    /// The row whose own cell this cell is, `<matrix>#<row id>`; [`cited_cells`] resolves it.
    #[serde(default, rename = "cites")]
    _cites: Option<String>,
    test: Option<String>,
    guarantee: Option<String>,
    gap: Option<String>,
    na: Option<String>,
    /// Oracle STRENGTH of a `test:` cell (guard #7, on oracle-tracked matrices):
    /// `independent` (a reader OUTSIDE rivet's decode family — foreign reader /
    /// source-vs-dest / hard-coded literal — catches a SHARED-decode value bug),
    /// `fail_loud` (asserts the error path, not a value compare), `differential`
    /// (sibling-vs-sibling, e.g. CDC==batch — the self-oracle that MISSES a shared
    /// bug), `self`. ABSENT on a `test:` cell defaults to `differential` (weak),
    /// so a new cell is assumed weak until proven independent.
    oracle: Option<String>,
}

impl Cell {
    /// Exactly one of test/guarantee/gap/na must be set; a `guarantee` cell may also name the test that pins its extra path.
    fn kind_count(&self) -> usize {
        [
            self.test.is_some() || self.guarantee.is_some(),
            self.gap.is_some(),
            self.na.is_some(),
        ]
        .into_iter()
        .filter(|set| *set)
        .count()
    }

    /// Is this a `test:` cell whose oracle could HIDE a shared-decode value bug?
    /// (`differential`/`self`, or an un-annotated test — weak by default.) The
    /// ratchet target: drive these to `independent`/`fail_loud`, never grow them.
    fn is_weak_oracle(&self) -> bool {
        self.test.is_some()
            && !matches!(
                self.oracle.as_deref(),
                Some("independent") | Some("fail_loud")
            )
    }
}

/// The valid `oracle:` strengths (typo-guarded).
const ORACLE_STRENGTHS: &[&str] = &["independent", "differential", "self", "fail_loud"];

/// Oracle-tracked matrices + their weak-oracle (differential/self/un-annotated)
/// ratchet ceiling. LOWER the ceiling each time a cell is upgraded from a
/// batch-differential to an INDEPENDENT oracle (a DuckDB/source re-read); never
/// raise it — the ratchet drives the shared-decode-blind self-oracle debt to 0.
const ORACLE_TRACKED: &[(&str, usize)] = &[
    // ratchet-pin: matrix-weak-oracles (review 2027-02-01) sum
    // CDC value-decode — the differential debt was ground to 0: every (type × SQL
    // engine) cell is now an INDEPENDENT DuckDB-vs-source oracle (via the ledger-generated
    // *_batch_and_cdc_deliver_every_ledger_row_alike tests) or a fail_loud/na,
    // never the shared-decode *_matches_batch self-oracle. Ceiling 0: any new
    // differential CDC-type cell fails CI.
    ("docs/cdc-type-fidelity-matrix.yaml", 0),
    // Batch type fidelity — 24 independent value cells (golden hard-coded + DuckDB/
    // pyarrow foreign readers); the last 6 schema-only cells were repointed to the
    // per-column null-profile source-vs-dest oracle. Ceiling 0.
    ("docs/type-fidelity-matrix.yaml", 0),
]; // ratchet-pin: end

impl Scenario {
    /// `(column, cell)` generated from the row's axis: its one cell under [`NO_AXIS`] when it varies over nothing, else one per declared column, each present unless the row `needs:` a capability, whose refused columns `capability_matrix_guard` derives.
    fn resolved_cells<'a>(&'a self, engines: &'a [String], path: &str) -> Vec<(&'a str, &'a Cell)> {
        if self.varies == Some(RowAxis::None) {
            let columns: BTreeSet<&String> = self.cells.keys().collect();
            assert!(
                columns.is_empty(),
                "{path} scenario '{}' declares `varies: none` and also carries the column cells {columns:?}: its one `cell:` stands for every column",
                self.id
            );
            let cell = self.cell.as_ref().unwrap_or_else(|| {
                panic!(
                    "{path} scenario '{}' declares `varies: none` and carries no `cell:`",
                    self.id
                )
            });
            return vec![(NO_AXIS, cell)];
        }
        assert!(
            self.cell.is_none(),
            "{path} scenario '{}' carries a `cell:` but varies over its columns: declare `varies: none` or write the column cells",
            self.id
        );
        let cited = cited_cells().get(&(path.to_string(), self.id.clone()));
        engines
            .iter()
            .filter_map(
                |eng| match (self.cells.get(eng), cited.and_then(|c| c.get(eng))) {
                    (_, Some(cell)) => Some((eng.as_str(), cell)),
                    (Some(cell), None) => Some((eng.as_str(), cell)),
                    (None, None) if !self.needs.is_empty() => None,
                    (None, None) => {
                        panic!("{path} scenario '{}' is missing column '{}'", self.id, eng)
                    }
                },
            )
            .collect()
    }
}

/// Every cited cell of every coverage ledger, by `(matrix, row id)` and column, as `dev/pytools/contract_cells.py --cites` resolves it.
fn cited_cells() -> &'static HashMap<(String, String), HashMap<String, Cell>> {
    static CITED: std::sync::OnceLock<HashMap<(String, String), HashMap<String, Cell>>> =
        std::sync::OnceLock::new();
    CITED.get_or_init(|| {
        let out = std::process::Command::new("python3")
            .args(["-m", "dev.pytools.contract_cells", "--cites"])
            .current_dir(repo_root())
            .output()
            .expect("python3 is a prerequisite of every gate script in this repo");
        assert!(
            out.status.success(),
            "contract_cells --cites: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let by_matrix: HashMap<String, HashMap<String, HashMap<String, Cell>>> =
            serde_json::from_slice(&out.stdout)
                .expect("contract_cells --cites prints one JSON object");
        by_matrix
            .into_iter()
            .flat_map(|(matrix, rows)| {
                rows.into_iter()
                    .map(move |(row, cells)| ((matrix.clone(), row), cells))
            })
            .collect()
    })
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn load_matrix(rel: &str) -> Matrix {
    let path = repo_root().join(rel);
    let text =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    serde_yaml_ng::from_str(&text).unwrap_or_else(|e| panic!("parse {rel}: {e}"))
}

/// Every `fn <name>` defined anywhere under src/ or tests/. Built once so the
/// per-cell existence check is a set lookup, not a re-scan.
fn all_fn_names() -> HashSet<String> {
    let mut names = HashSet::new();
    for dir in ["src", "crates", "tests"] {
        collect_fn_names(&repo_root().join(dir), &mut names);
    }
    names
}

/// Every fn under src/ or tests/ that actually RUNS as a test — i.e. one carrying a
/// test attribute (`#[test]`, `#[tokio::test]`, `#[rstest]`, `#[test_case(..)]`).
///
/// [`all_fn_names`] answers "does this name exist", which is one step short of what a
/// `test:` cell claims. A helper (`manifest_count`, `seed_pg_wide_table`) satisfies the
/// existence check while proving nothing, so "fill the gap" can be faked by naming a
/// helper — the ledger-grading sibling of "a coverage ledger must grade the CALL SITE,
/// not the definition". This set is the call-site half: a cell may only name something
/// the test runner will execute.
pub(super) fn all_test_fn_names() -> HashSet<String> {
    let mut names = HashSet::new();
    for dir in ["src", "crates", "tests"] {
        collect_test_fn_names(&repo_root().join(dir), &mut names);
    }
    names
}

/// Is this line a TEST attribute (not `#[cfg(test)]`, not `#[ignore]`)? Compares the
/// attribute path only — `#[test]`, `#[tokio::test]`, `#[rstest]`, `#[test_case(..)]`.
fn is_test_attr(line: &str) -> bool {
    let Some(rest) = line.trim_start().strip_prefix("#[") else {
        return false;
    };
    let path: &str = rest.split(['(', ']', '=']).next().unwrap_or("").trim();
    path == "test" || path.ends_with("::test") || path == "rstest" || path == "test_case"
}

fn collect_test_fn_names(dir: &Path, out: &mut HashSet<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_test_fn_names(&path, out);
            continue;
        }
        if path.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let Some(text) = super::source_tree::text(&path) else {
            continue;
        };
        let mut armed = false;
        for line in text.lines() {
            let t = line.trim_start();
            if is_test_attr(t) {
                armed = true;
                continue;
            }
            if t.starts_with("#[") || t.starts_with("//") || t.is_empty() {
                continue; // #[ignore]/#[should_panic]/docs sit between the attr and the fn
            }
            let mut rest = t;
            for prefix in ["pub(crate) ", "pub(super) ", "pub ", "async ", "unsafe "] {
                if let Some(r) = rest.strip_prefix(prefix) {
                    rest = r;
                }
            }
            if armed
                && let Some(rest) = rest.strip_prefix("fn ")
                && let Some(name) = rest
                    .split(|c: char| !c.is_alphanumeric() && c != '_')
                    .next()
                && !name.is_empty()
            {
                out.insert(name.to_string());
            }
            armed = false;
        }
        out.extend(generated_cell_bodies(text));
    }
}

/// The plain fns a `state_cells!(fn <body>)` invocation expands into `#[test]` cells, as `dev/pytools/test_checks.py` reads them.
fn generated_cell_bodies(text: &str) -> Vec<String> {
    use std::io::Write as _;
    if !text.contains("state_cells!(") {
        return Vec::new();
    }
    let mut scan = std::process::Command::new("python3")
        .args(["dev/pytools/test_checks.py", "--cell-bodies"])
        .current_dir(repo_root())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("python3 is a prerequisite of every gate script in this repo");
    scan.stdin
        .take()
        .expect("a piped stdin")
        .write_all(text.as_bytes())
        .expect("the scan reads its stdin");
    let out = scan.wait_with_output().expect("the scan ends");
    assert!(
        out.status.success(),
        "python3 dev/pytools/test_checks.py --cell-bodies exited {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::to_string)
        .collect()
}

fn collect_fn_names(dir: &Path, out: &mut HashSet<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_fn_names(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            let Ok(text) = std::fs::read_to_string(&path) else {
                continue;
            };
            for line in text.lines() {
                // Cheap `fn <ident>` scan — good enough to catch a mapped test
                // name that no longer exists (the failure mode we guard). Strip
                // visibility/async modifiers first: a bare `fn `-only scan
                // would false-orphan a matrix test declared `pub fn`/`async fn`
                // (latent fragility the matrix audit flagged).
                let mut rest = line.trim_start();
                for prefix in [
                    "pub(crate) ",
                    "pub(super) ",
                    "pub ",
                    "async ",
                    "const ",
                    "unsafe ",
                ] {
                    if let Some(r) = rest.strip_prefix(prefix) {
                        rest = r;
                    }
                }
                if let Some(rest) = rest.strip_prefix("fn ")
                    && let Some(name) = rest
                        .split(|c: char| !c.is_alphanumeric() && c != '_')
                        .next()
                    && !name.is_empty()
                {
                    out.insert(name.to_string());
                }
            }
        }
    }
}

#[test]
fn matrix_every_cell_is_exactly_one_kind() {
    for (path, _) in MATRICES {
        let matrix = load_matrix(path);
        assert!(!matrix.scenarios.is_empty(), "{path} has no scenarios");
        assert!(
            !matrix.engines.is_empty(),
            "{path} declares no engines/columns"
        );
        for sc in &matrix.scenarios {
            let runner_cells = sc.runners.iter().map(|(r, c)| (r.as_str(), c));
            for (eng, cell) in sc
                .resolved_cells(&matrix.engines, path)
                .into_iter()
                .chain(runner_cells)
            {
                assert_eq!(
                    cell.kind_count(),
                    1,
                    "{path} scenario '{}' column '{}': a cell must be exactly one of test/guarantee/gap/na",
                    sc.id,
                    eng
                );
            }
        }
    }
}

#[test]
fn matrix_every_mapped_test_exists() {
    let fns = all_fn_names();
    for (path, _) in MATRICES {
        let matrix = load_matrix(path);
        for sc in &matrix.scenarios {
            for (eng, cell) in sc.resolved_cells(&matrix.engines, path) {
                if let Some(test) = &cell.test {
                    assert!(
                        fns.contains(test),
                        "{path} scenario '{}' column '{}' maps to test `{}`, but no `fn {}` exists \
                         under src/ or tests/ — a renamed/deleted test orphaned a matrix cell",
                        sc.id,
                        eng,
                        test,
                        test
                    );
                }
            }
        }
    }
}

/// Matrices whose `test:` cells legitimately name something that is NOT a `#[test]` fn,
/// each with the reason. Keep this list at one entry unless a ledger genuinely grades a
/// non-`cargo test` runner.
const NON_TEST_CELL_MATRICES: &[(&str, &str)] = &[(
    "docs/fuzz-matrix.yaml",
    "cells name cargo-fuzz ENTRY fns in src/fuzz.rs (driven by fuzz.yml nightly), which \
     are `pub fn`, not `#[test]` fns — asserted to live in src/fuzz.rs instead",
)];

/// Guard #3b — a `test:` cell must name a fn the test runner EXECUTES, not merely one
/// that exists. [`matrix_every_mapped_test_exists`] accepts any `fn <name>` anywhere
/// under src/ or tests/, so a helper (`manifest_count`, `chunk_run_id`, a seeding fn)
/// satisfies it while proving nothing — and that is the cheapest way to make a `gap`
/// look filled, which is exactly the move the gap ratchet makes tempting. Same rule as
/// `every_gate_function_has_a_call_site` in release_gate_matrix_guard: registration is a
/// claim about behaviour, only the runnable call site is evidence.
#[test]
fn matrix_mapped_tests_are_real_test_functions() {
    let test_fns = all_test_fn_names();
    // Parse sanity: a broken collector would silently accept everything.
    assert!(
        test_fns.len() > 500 && test_fns.contains("matrix_every_mapped_test_exists"),
        "test-attribute scan produced {} names — the collector is broken, so this guard \
         would pass vacuously",
        test_fns.len()
    );
    let fuzz_src = std::fs::read_to_string(repo_root().join("src/fuzz.rs")).unwrap_or_default();
    for (path, _) in MATRICES {
        let exempt = NON_TEST_CELL_MATRICES.iter().find(|(p, _)| p == path);
        let matrix = load_matrix(path);
        for sc in &matrix.scenarios {
            for (eng, cell) in sc.resolved_cells(&matrix.engines, path) {
                let Some(name) = &cell.test else { continue };
                if test_fns.contains(name) {
                    continue;
                }
                let Some((_, why)) = exempt else {
                    panic!(
                        "{path} scenario '{}' column '{}' maps to `{name}`, which exists but \
                         carries NO test attribute (#[test]/#[tokio::test]/…) — a helper fn is \
                         not a proof. Name the test that RUNS, or record the cell as a `gap:` \
                         with the reason.",
                        sc.id, eng
                    );
                };
                assert!(
                    fuzz_src.contains(&format!("fn {name}(")),
                    "{path} scenario '{}' column '{}' maps to `{name}`, which is neither a \
                     #[test] fn nor a fuzz entry point in src/fuzz.rs. The exemption is: {why}",
                    sc.id,
                    eng
                );
            }
        }
    }
}

/// Every fuzz-matrix `test:` cell names a target that is wired END TO END:
/// the `rivet::fuzz` entry fn (src/fuzz.rs), the libFuzzer binary
/// (fuzz/fuzz_targets/<name>.rs + a `[[bin]]` in fuzz/Cargo.toml), and the
/// nightly workflow's target list (.github/workflows/fuzz.yml). The sibling
/// check above stops at the entry fn — which is exactly how
/// `spill_frame_decode` shipped half-wired (fn + matrix cell present, CI
/// wiring absent) until a review caught it by eye (2026-08-29). A fuzz target
/// nothing RUNS is a matrix cell about a binary that never executes.
#[test]
fn every_fuzz_matrix_target_is_fully_wired() {
    let root = repo_root();
    let fuzz_src = std::fs::read_to_string(root.join("src/fuzz.rs")).expect("read src/fuzz.rs");
    let cargo =
        std::fs::read_to_string(root.join("fuzz/Cargo.toml")).expect("read fuzz/Cargo.toml");
    let workflow =
        std::fs::read_to_string(root.join(".github/workflows/fuzz.yml")).expect("read fuzz.yml");
    let matrix = load_matrix("docs/fuzz-matrix.yaml");
    let mut names = std::collections::BTreeSet::new();
    for sc in &matrix.scenarios {
        for (_, cell) in sc.resolved_cells(&matrix.engines, "docs/fuzz-matrix.yaml") {
            if let Some(name) = &cell.test {
                names.insert(name.clone());
            }
        }
    }
    assert!(
        names.len() >= 4,
        "fuzz-matrix declares only {} target name(s) — the ledger shrank or the parse broke",
        names.len()
    );
    for name in &names {
        assert!(
            fuzz_src.contains(&format!("fn {name}(")),
            "fuzz target `{name}`: no `fn {name}(` entry in src/fuzz.rs"
        );
        assert!(
            cargo.contains(&format!("name = \"{name}\"")),
            "fuzz target `{name}`: no [[bin]] in fuzz/Cargo.toml — `cargo fuzz run {name}` \
             cannot build it"
        );
        assert!(
            root.join(format!("fuzz/fuzz_targets/{name}.rs")).is_file(),
            "fuzz target `{name}`: fuzz/fuzz_targets/{name}.rs does not exist"
        );
        assert!(
            workflow.contains(name.as_str()),
            "fuzz target `{name}`: absent from .github/workflows/fuzz.yml's target list — \
             the binary exists and nothing ever runs it"
        );
    }
}

/// The axis a row of the ledger at `path` varies over when it states none: the axis of its columns.
fn ledger_axis(path: &str, matrix: &Matrix) -> Option<RowAxis> {
    if RUNNER_LEDGERS.contains(&path) {
        return Some(RowAxis::Runner);
    }
    let name = matrix.axis.as_deref()?;
    column_axes()
        .into_iter()
        .find(|(axis, _, _)| *axis == name)
        .and_then(|(_, row, _)| row)
}

/// A row states the axis its ledger's columns are, or none; never another ledger's axis.
#[test]
fn every_row_varies_over_its_ledger_axis_or_nothing() {
    let mut nothing = 0;
    for (path, _) in MATRICES {
        let matrix = load_matrix(path);
        let own = ledger_axis(path, &matrix);
        for sc in &matrix.scenarios {
            match sc.varies {
                None => {}
                Some(RowAxis::None) => nothing += 1,
                Some(axis) => assert_eq!(
                    Some(axis),
                    own,
                    "{path} scenario '{}' declares `varies: {axis:?}`, but the ledger's columns are {own:?}",
                    sc.id
                ),
            }
        }
    }
    super::nonvacuity::require_enumerated(
        nothing,
        80,
        "ledger rows that declare `varies: none`",
        "The rows that vary over nothing moved or the field was renamed: re-point the reader.",
    );
}

/// A ledger of one row over `engines`, parsed as the guard parses a docs ledger.
fn fixture(row: &str) -> Matrix {
    let text =
        format!("axis: SourceType\nengines: [postgres, mysql]\nscenarios:\n  - id: r\n{row}");
    serde_yaml_ng::from_str(&text).expect("the fixture parses")
}

/// A row that declares `varies: none` resolves to its one cell under the no-axis label.
#[test]
fn a_row_that_varies_over_nothing_resolves_to_its_one_cell() {
    let m = fixture("    varies: none\n    cell: { test: t }\n");
    let cells = m.scenarios[0].resolved_cells(&m.engines, "fixture");
    let got: Vec<(&str, Option<&str>)> = cells
        .iter()
        .map(|(c, cell)| (*c, cell.test.as_deref()))
        .collect();
    assert_eq!(got, vec![(NO_AXIS, Some("t"))]);
}

/// A per-engine prose `na` cell re-added beside a row's one cell is refused.
#[test]
#[should_panic(expected = "declares `varies: none` and also carries the column cells")]
fn a_row_that_varies_over_nothing_and_keeps_a_prose_na_column_is_refused() {
    let m = fixture(
        "    varies: none\n    cell: { test: t }\n    mysql: { na: \"does not depend on the source engine\" }\n",
    );
    m.scenarios[0].resolved_cells(&m.engines, "fixture");
}

/// A lone `cell:` on a row that varies over its columns is refused.
#[test]
#[should_panic(expected = "carries a `cell:` but varies over its columns")]
fn a_column_row_with_a_lone_cell_is_refused() {
    let m = fixture("    cell: { test: t }\n    postgres: { test: t }\n    mysql: { test: t }\n");
    m.scenarios[0].resolved_cells(&m.engines, "fixture");
}

#[test]
fn matrix_gaps_do_not_exceed_ratchet() {
    for (path, ceiling) in MATRICES {
        let matrix = load_matrix(path);
        let gaps: usize = matrix
            .scenarios
            .iter()
            .flat_map(|sc| sc.resolved_cells(&matrix.engines, path))
            .filter(|(_, c)| c.gap.is_some())
            .count();
        // Exactly-equal is the ratchet in BOTH directions: `> ceiling` means a gap
        // was ADDED (fill it — gaps can't grow); `< ceiling` means one was FILLED
        // (lower the ceiling in MATRICES to lock the win).
        assert_eq!(
            gaps, *ceiling,
            "{path} has {gaps} admitted gaps; the ratchet expects exactly {ceiling}. \
             If {gaps} > {ceiling}: you ADDED a gap — fill it with a test (gaps cannot grow). \
             If {gaps} < {ceiling}: you FILLED one — lower the ceiling in MATRICES to {gaps}."
        );
    }
}

/// The SourceType labels: for sibling matrix guards that keep an engine list and must fail if it drifts from the enum.
pub(crate) fn source_engine_variants() -> HashSet<String> {
    SourceType::ALL
        .iter()
        .map(|s| s.label().to_string())
        .collect()
}

/// The `ExportTarget` labels: for sibling matrix guards keyed on warehouse targets.
pub(crate) fn export_target_labels() -> BTreeSet<String> {
    ExportTarget::ALL
        .iter()
        .map(|t| t.label().to_string())
        .collect()
}

/// Every column axis a ledger can name in `axis:`, the axis its rows vary over, and its columns read from the `ALL` of the enum that declares it, spelled by that enum's own label.
fn column_axes() -> Vec<(&'static str, Option<RowAxis>, BTreeSet<String>)> {
    vec![
        (
            "SourceType",
            Some(RowAxis::Engine),
            source_engine_variants().into_iter().collect(),
        ),
        (
            "ExportTarget",
            Some(RowAxis::Target),
            export_target_labels(),
        ),
        (
            "DestinationType",
            Some(RowAxis::Target),
            DestinationType::ALL
                .iter()
                .map(|d| d.label().to_string())
                .collect(),
        ),
        (
            "LoadTargetKind",
            Some(RowAxis::Target),
            LoadTargetKind::ALL
                .iter()
                .map(|k| k.label().to_string())
                .collect(),
        ),
        (
            "LoadMode",
            None,
            LoadMode::ALL
                .iter()
                .map(|m| m.ledger_str().to_string())
                .collect(),
        ),
    ]
}

/// The ledgers in `MATRICES` whose columns are not an enum's `ALL`, each with why.
const NOT_ENUM_KEYED: &[(&str, &str)] = &[
    (
        RUNNER_MATRIX,
        "columns are the batch runners and cdc, graded by runner_matrix_columns_are_derived_from_the_batch_runners",
    ),
    (
        DURABILITY_MATRIX,
        "columns are the batch runners and cdc, graded by runner_matrix_columns_are_derived_from_the_batch_runners",
    ),
    (
        "docs/cli-surface-matrix.yaml",
        "columns are the state-inspect report commands, a subset of the Role::Report leaves in src/cli/roles.rs, not one enum (2026-12-13)",
    ),
    (
        "docs/config-validation-matrix.yaml",
        "columns are the two properties of a ConfigRule row, not an enum",
    ),
    (
        "docs/csv-fidelity-matrix.yaml",
        "columns are the two CSV properties, not an enum",
    ),
];

/// The columns missing from, and the columns not in, `want`, for a declared list (a repeated column is reported as extra).
fn column_diff(declared: &[String], want: &BTreeSet<String>) -> (Vec<String>, Vec<String>) {
    let mut seen = BTreeSet::new();
    let extra = declared
        .iter()
        .filter(|c| !want.contains(*c) || !seen.insert(c.as_str()))
        .cloned()
        .collect();
    let missing = want
        .iter()
        .filter(|c| !declared.contains(c))
        .cloned()
        .collect();
    (missing, extra)
}

/// GENERATIVE column-completeness: a ledger declares the enum it is keyed on in `axis:` and its columns equal that enum's `ALL`; a ledger without `axis:` is listed in `NOT_ENUM_KEYED`.
#[test]
fn matrix_columns_equal_the_axis_enum_they_are_keyed_on() {
    let axes = column_axes();
    for (path, _) in NOT_ENUM_KEYED {
        assert!(
            MATRICES.iter().any(|(m, _)| m == path),
            "{path} is listed in NOT_ENUM_KEYED but is not a ledger in MATRICES"
        );
    }
    for (path, _) in MATRICES {
        let matrix = load_matrix(path);
        let unkeyed = NOT_ENUM_KEYED.iter().any(|(p, _)| p == path);
        let Some(name) = matrix.axis.as_deref() else {
            assert!(
                unkeyed,
                "{path} declares no `axis:` and is not listed in NOT_ENUM_KEYED: name the enum its \
                 columns are, or list the ledger with the reason it is not enum-keyed"
            );
            continue;
        };
        assert!(
            !unkeyed,
            "{path} is listed in NOT_ENUM_KEYED and also declares `axis: {name}`: drop one"
        );
        let Some((_, _, want)) = axes.iter().find(|(axis, _, _)| *axis == name) else {
            let known: Vec<&str> = axes.iter().map(|(axis, _, _)| *axis).collect();
            panic!(
                "{path} declares `axis: {name}`, an enum this guard does not know; known: {known:?}"
            );
        };
        let diff = column_diff(&matrix.engines, want);
        assert_eq!(
            diff,
            (Vec::<String>::new(), Vec::<String>::new()),
            "{path} is keyed on {name} and must declare exactly {name}::ALL; the diff is (missing, \
             not a variant or repeated). A new variant gets a column with a test/gap/na cell per \
             scenario"
        );
    }
}

/// The RivetType FAMILY → cdc-type scenario id each variant must map to: the
/// authoritative type enumeration paired with the required matrix row. Parametric
/// variants (`Decimal{}`, `Time{}`, `Timestamp{}`, `List{}`) map by family;
/// `Unsupported` is not a real column type (n/a by nature) and is excluded below.
const RIVET_TYPE_ROWS: &[(&str, &str)] = &[
    ("Bool", "type_boolean"),
    ("Int16", "type_integer_families"),
    ("Int32", "type_integer_families"),
    ("Int64", "type_integer_families"),
    ("UInt64", "type_integer_families"),
    ("Float32", "type_float"),
    ("Float64", "type_float"),
    ("Decimal", "type_decimal"),
    ("Date", "type_date_time"),
    ("Time", "type_date_time"),
    ("Timestamp", "type_timestamp_tz"),
    ("String", "type_text"),
    ("Text", "type_text"),
    ("Binary", "type_binary"),
    ("Json", "type_json"),
    ("Uuid", "type_uuid"),
    ("Enum", "type_enum"),
    ("Interval", "type_interval"),
    ("List", "type_list"),
];

/// GENERATIVE row-completeness (the row-axis sibling of the column guard): `RIVET_TYPE_ROWS` names exactly the `RivetType` variants, `Unsupported` apart, and every row it maps to exists in the CDC type-fidelity matrix. A new `RivetType` cannot ship without a CDC-fidelity row.
#[test]
fn matrix_cdc_type_rows_cover_every_rivet_type() {
    let variants: BTreeSet<&str> = RivetType::VARIANT_NAMES
        .into_iter()
        .filter(|v| *v != "Unsupported")
        .collect();
    let mapped: BTreeSet<&str> = RIVET_TYPE_ROWS.iter().map(|(v, _)| *v).collect();
    assert_eq!(
        mapped, variants,
        "RIVET_TYPE_ROWS must name exactly the RivetType variants (Unsupported apart). A NEW type \
         must not ship without a CDC-fidelity row: map it to a `type_*` scenario (add the row to \
         docs/cdc-type-fidelity-matrix.yaml if it is a new family)"
    );
    let matrix = load_matrix("docs/cdc-type-fidelity-matrix.yaml");
    let ids: HashSet<&str> = matrix.scenarios.iter().map(|s| s.id.as_str()).collect();
    for (variant, scenario) in RIVET_TYPE_ROWS {
        assert!(
            ids.contains(scenario),
            "RivetType::{variant} maps to cdc-type row '{scenario}', MISSING from \
             docs/cdc-type-fidelity-matrix.yaml: add the scenario (a test/gap/na cell per engine)"
        );
    }
}

/// GENERATIVE row-completeness for the cycle ledger: one row per `ExportMode` variant per
/// `ExportTarget` variant, named `cycle_<mode>_<target>`, no more and no fewer. A new mode or a
/// new warehouse cannot ship without saying what its three cycles do on every engine.
#[test]
fn matrix_cycle_rows_cover_every_mode_and_target() {
    let want: BTreeSet<String> = ExportMode::ALL
        .iter()
        .flat_map(|m| {
            export_target_labels()
                .into_iter()
                .map(move |t| format!("cycle_{}_{t}", m.as_str()))
        })
        .collect();
    let matrix = load_matrix("docs/cycle-matrix.yaml");
    let have: BTreeSet<String> = matrix.scenarios.iter().map(|s| s.id.clone()).collect();
    assert_eq!(
        have, want,
        "docs/cycle-matrix.yaml rows must be exactly ExportMode x ExportTarget: a missing row \
         is a mode or a warehouse whose three cycles nobody grades, an extra row names a mode \
         or warehouse the product does not have"
    );
}

/// Guard #7 — GENERATIVE oracle-strength ratchet. Guards #1-#6 ensure a cell
/// EXISTS and names a real test; this one grades HOW STRONG that test's oracle is.
/// A `differential` cell (CDC==batch) is a self-oracle over the SHARED decode — it
/// passes a bug both siblings share (the class the value-checksum Form A also
/// misses, and that the audit found hiding #5/#6/#8). The ratchet counts the weak
/// (differential / self / un-annotated) cells per tracked matrix and forbids the
/// count from GROWING; upgrading a cell to an INDEPENDENT oracle (a DuckDB /
/// source-vs-dest re-read, outside rivet's decode family) lowers the ceiling. So
/// the shared-decode self-oracle debt is visible and can only shrink.
#[test]
fn matrix_oracle_strength_ratchet() {
    for (path, ceiling) in ORACLE_TRACKED {
        let matrix = load_matrix(path);
        let mut weak = 0usize;
        for sc in &matrix.scenarios {
            for (eng, cell) in sc.resolved_cells(&matrix.engines, path) {
                // Typo-guard any declared strength.
                if let Some(o) = cell.oracle.as_deref() {
                    assert!(
                        ORACLE_STRENGTHS.contains(&o),
                        "{path} scenario '{}' column '{}' has oracle: '{o}' — must be one of {ORACLE_STRENGTHS:?}",
                        sc.id,
                        eng
                    );
                    // `oracle:` only means something on a `test:` cell.
                    assert!(
                        cell.test.is_some(),
                        "{path} scenario '{}' column '{}' declares oracle: '{o}' but is not a `test` cell",
                        sc.id,
                        eng
                    );
                }
                weak += usize::from(cell.is_weak_oracle());
            }
        }
        assert_eq!(
            weak, *ceiling,
            "{path} has {weak} WEAK-oracle cells (differential / self / un-annotated); the \
             ratchet expects exactly {ceiling}. If {weak} > {ceiling}: you added a weak cell — \
             give it an INDEPENDENT oracle (DuckDB/source re-read) or fail_loud, not a \
             batch-differential. If {weak} < {ceiling}: you UPGRADED one — lower the ceiling in \
             ORACLE_TRACKED to {weak} to lock the win."
        );
    }
}

/// Every `docs/*matrix*.yaml` on disk is either ratcheted here or exempted by
/// name — and every exemption names a guard file that EXISTS.
///
/// The dimension is the GLOB, not a list: a hand-written list of ledgers cannot
/// notice a ledger nobody added to it, which is the defect this repo has now
/// corrected in five places. Before this, `MATRICES` held 20 of 25 and the other
/// five were invisible; one of them was not even valid YAML.
#[test]
fn every_coverage_ledger_is_ratcheted_here_or_exempted_by_name() {
    let docs = repo_root().join("docs");
    let mut on_disk: Vec<String> = std::fs::read_dir(&docs)
        .expect("read docs/")
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains("matrix") && n.ends_with(".yaml"))
        .map(|n| format!("docs/{n}"))
        .collect();
    on_disk.sort();
    assert!(
        on_disk.len() >= 20,
        "found only {} ledger(s) under docs/ — the glob lost its subject, and an \
         empty dimension is exactly the failure this check replaces: {on_disk:?}",
        on_disk.len()
    );

    let ratcheted: Vec<&str> = MATRICES.iter().map(|(f, _)| *f).collect();
    let exempt: Vec<&str> = EXEMPT.iter().map(|(f, _)| *f).collect();
    let ungoverned: Vec<&String> = on_disk
        .iter()
        .filter(|f| !ratcheted.contains(&f.as_str()) && !exempt.contains(&f.as_str()))
        .collect();
    assert!(
        ungoverned.is_empty(),
        "these coverage ledgers are governed by nothing — add them to MATRICES \
         (with a ratchet) or to EXEMPT (naming the guard that covers them): {ungoverned:?}"
    );

    // An exemption is a CLAIM about another guard. Check the claim.
    for (ledger, guard) in EXEMPT {
        assert!(
            repo_root().join(guard).exists(),
            "{ledger} is exempted on the grounds that {guard} covers it, and that \
             file does not exist"
        );
        assert!(
            on_disk.contains(&ledger.to_string()),
            "{ledger} is exempted but no longer exists — delete the exemption"
        );
    }
    for (ledger, _) in MATRICES {
        assert!(
            on_disk.contains(&ledger.to_string()),
            "{ledger} is ratcheted but no longer exists — delete the entry"
        );
    }
}

/// Every YAML under `docs/` actually parses as YAML.
///
/// A NEW axis, not a duplicate of the cell checks above: those read a ledger's
/// CONTENT and only run on the files they know about. This asks whether a file
/// is the format it claims to be, which nothing asked — `scenario-artifact-
/// matrix.yaml` had three keys at column 0 among siblings indented 6 and was
/// unparseable for as long as anyone can tell, because both of its readers scan
/// lines and `strip()` them instead of parsing. It worked by luck: the day a
/// reader is switched to a real parser, the harness breaks rather than the file.
#[test]
fn every_docs_yaml_parses_as_yaml() {
    let docs = repo_root().join("docs");
    let mut checked = 0;
    for entry in std::fs::read_dir(&docs).expect("read docs/") {
        let path = entry.expect("dir entry").path();
        if path.extension().and_then(|e| e.to_str()) != Some("yaml") {
            continue;
        }
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {name}: {e}"));
        serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&text)
            .unwrap_or_else(|e| panic!("docs/{name} is not valid YAML: {e}"));
        checked += 1;
    }
    assert!(
        checked >= 20,
        "parsed only {checked} YAML file(s) under docs/ — the walk found nothing to grade"
    );
}

// ── Guard #8: the runner axis, derived from BatchRunner::ALL ─────────────────

const COMMIT_DRAIN: &str = "commit::record_part(";
const FAN_IN_DRAIN: &str = "fan_in::FanIn::default()";
const INLINE_DRAIN: &str = "fan_in::commit_unit(";
const CHUNK_DRIVE: &str = "drive_chunk(";
const PAGE_DRIVE: &str = "drive_page(";
const CDC_DRAIN: &str = "].record_part(";
const CDC_ROOT: &str = "src/pipeline/cdc";

const RUNNER_MATRIX: &str = "docs/runner-coverage-matrix.yaml";
const DURABILITY_MATRIX: &str = "docs/durability-ordering-matrix.yaml";
/// The ledgers whose columns are the batch runners and cdc.
const RUNNER_LEDGERS: [&str; 2] = [RUNNER_MATRIX, DURABILITY_MATRIX];

/// The seam ADR-0028 funnels the export TAIL through, and the one function
/// allowed to call it. An allowlist rather than a count, so the exception a
/// future dispatcher needs is written down WITH its reason (the shape
/// `runner_frame_gate` already uses for the destination door).
const TAIL_SEAM: &str = "finalize_export(";
const TAIL_SEAM_CALLERS: &[(&str, &str)] = &[(
    "execute_resolved_plan",
    "THE dispatcher — ADR-0028 applies the tail here, once, between the runner returning \
     and finalize_manifest",
)];

/// Every top-level fn under `src/pipeline` whose body calls `needle`, mapped to
/// the first call site (`rel:line`) so a failure can name its witness.
///
/// Three things this deliberately does NOT count, each of them a way a text
/// guard goes blind in the safe-looking direction:
///
/// * a COMMENT naming the call — `runner_frame_gate` was satisfiable by a doc
///   mention of the very call it demanded. Honesty about strength: no comment in
///   the tree forges either token TODAY, so stripping changes no verdict now. The
///   nearest is `parallel_checkpoint.rs:430`, which writes
///   `commit::record_part(state=None)` in prose inside a fn that is already a
///   commit loop by its real drain at :578 — a rename away from mattering. Three
///   runner files (single, keyset ×3, mongo_parallel) DO name
///   `finalize::finalize_export` in their tail comments; they escape only because
///   they write it without the trailing `(`. Verified by
///   removing the strip and re-running: still green — which is why this bullet
///   says "defence against the class", not "load-bearing today".
/// * a `#[cfg(test)]` block — a unit test that calls the seam is not a runner.
///   This one IS load-bearing: `finalize.rs`'s own unit tests call the seam
///   twice, and counting them would make the seam look re-applied.
/// * the DECLARATION line: `fn finalize_export(` is not a call to itself.
fn top_level_callers_of(needle: &str) -> BTreeMap<String, String> {
    top_level_callers_in("src/pipeline", needle)
}

/// [`top_level_callers_of`] over any source directory.
fn top_level_callers_in(dir: &str, needle: &str) -> BTreeMap<String, String> {
    let root = repo_root().join(dir);
    let mut out = BTreeMap::new();
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("read src/pipeline") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            // `sink/tests.rs` is a `#[cfg(test)] mod tests;` body in its own
            // file, so the in-file cfg(test) skip below cannot see it: a unit
            // test there would otherwise register as a runner.
            if path.file_stem().and_then(|e| e.to_str()) == Some("tests") {
                continue;
            }
            let rel = path
                .strip_prefix(repo_root())
                .expect("under repo root")
                .to_string_lossy()
                .replace('\\', "/");
            let text = std::fs::read_to_string(&path).expect("read source");
            scan_top_level_callers(&text, &rel, needle, &mut out);
        }
    }
    out
}

/// [`top_level_callers_of`] for one file. Brace depth decides what "top level"
/// means, so a nested fn or a worker closure is attributed to the fn that owns
/// it — which is what a "commit loop" is: the loop, not the closure inside it.
fn scan_top_level_callers(text: &str, rel: &str, needle: &str, out: &mut BTreeMap<String, String>) {
    let mut depth: i64 = 0;
    let mut current: Option<String> = None;
    // `Some(d)` while inside a `#[cfg(test)]` item whose body opened at depth d.
    let mut skip_below: Option<i64> = None;
    let mut pending_cfg_test = false;
    for (i, line) in text.lines().enumerate() {
        let code = line.split("//").next().unwrap_or("");
        let before = depth;
        let top_level = before == 0 && !line.starts_with([' ', '\t']);
        if skip_below.is_none() {
            if top_level && code.trim_start().starts_with("#[cfg(test)]") {
                pending_cfg_test = true;
            } else if top_level && let Some(name) = top_level_fn_name(code) {
                current = Some(name);
            } else if code.contains(needle)
                && let Some(owner) = &current
            {
                out.entry(owner.clone())
                    .or_insert_with(|| format!("{rel}:{}", i + 1));
            }
        }
        depth += i64::try_from(code.matches('{').count()).unwrap()
            - i64::try_from(code.matches('}').count()).unwrap();
        depth = depth.max(0);
        if pending_cfg_test {
            if depth > before {
                // The cfg(test) item's body just opened — skip until it closes.
                skip_below = Some(before);
                pending_cfg_test = false;
                current = None;
            } else if code.trim_end().ends_with(';') {
                // `#[cfg(test)] mod tests;` — the file is walked on its own, and
                // nothing to skip here.
                pending_cfg_test = false;
            }
        }
        if let Some(d) = skip_below
            && depth <= d
        {
            skip_below = None;
        }
    }
}

/// `pub(crate) async fn foo(` → `Some("foo")`, for a line at column 0.
fn top_level_fn_name(code: &str) -> Option<String> {
    let mut rest = code.trim_start();
    if let Some(after) = rest.strip_prefix("pub") {
        rest = match after.strip_prefix('(') {
            Some(vis) => vis.split_once(')')?.1.trim_start(),
            None => after.trim_start(),
        };
    }
    for kw in ["const ", "async ", "unsafe ", "extern "] {
        if let Some(r) = rest.strip_prefix(kw) {
            rest = r.trim_start();
        }
    }
    let name: String = rest
        .strip_prefix("fn ")?
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    (!name.is_empty()).then_some(name)
}

/// The columns of a runner ledger: every `BatchRunner` the dispatcher can pick, then the CDC drain.
fn runner_columns() -> Vec<String> {
    BatchRunner::ALL
        .iter()
        .map(|r| r.label().to_string())
        .chain(["cdc".to_string()])
        .collect()
}

/// Every top-level fn under `src/pipeline` that commits units: the loops a tail-seam caller could be.
fn commit_loops() -> BTreeMap<String, String> {
    let mut loops = top_level_callers_of(COMMIT_DRAIN);
    loops.extend(top_level_callers_of(FAN_IN_DRAIN));
    loops.extend(top_level_callers_of(INLINE_DRAIN));
    loops.extend(top_level_callers_of(CHUNK_DRIVE));
    loops.extend(top_level_callers_of(PAGE_DRIVE));
    loops.extend(top_level_callers_in(CDC_ROOT, CDC_DRAIN));
    loops
}

/// The runner ledgers declare exactly `BatchRunner::ALL` plus `cdc`, and the cdc column still names a live drain.
#[test]
fn runner_matrix_columns_are_derived_from_the_batch_runners() {
    super::nonvacuity::require_needle(
        &super::nonvacuity::subject_text("src/pipeline/cdc/sink.rs"),
        "src/pipeline/cdc/sink.rs",
        CDC_DRAIN,
        1,
        "If the CDC sink's commit call moved, re-point CDC_DRAIN: the cdc column is witnessed by it.",
    );
    assert!(
        top_level_callers_in(CDC_ROOT, CDC_DRAIN).contains_key("roll_all"),
        "the cdc column names no live drain: `roll_all` no longer calls {CDC_DRAIN}"
    );
    let expected = runner_columns();
    for ledger in RUNNER_LEDGERS {
        let matrix = load_matrix(ledger);
        let declared: HashSet<&str> = matrix.engines.iter().map(String::as_str).collect();
        for column in &expected {
            assert!(
                declared.contains(column.as_str()),
                "{ledger} declares no column '{column}', which BatchRunner::ALL (plus cdc) \
                 derives: add it to `engines:` and a test/na/gap cell to every scenario"
            );
        }
        for column in &matrix.engines {
            assert!(
                expected.contains(column),
                "{ledger} declares column '{column}', which is neither a BatchRunner label nor \
                 cdc: delete it, or add the runner to BatchRunner::ALL"
            );
        }
        assert_eq!(
            matrix.engines.len(),
            expected.len(),
            "{ledger} declares a column twice: {:?}",
            matrix.engines
        );
    }
}

/// The ADR-0028 tail is applied at ONE seam — which is what lets several rows of
/// the runner ledger be runner-AGNOSTIC instead of a cell per runner.
///
/// Before ADR-0028 the drift gate, the Form-B harvest and the shape-drift warn
/// were re-assembled by hand in seven commit loops, and the ledger graded each
/// one because each could forget. They now run once, from the CommitLedger the
/// runners feed, in `finalize_export` — so those rows say `na: shared seam` and
/// the honest guard for them is not more cells, it is this: that the seam has
/// exactly one caller and no runner re-applies it.
///
/// That claim was prose in three `what:` fields and nothing checked it. If a
/// runner starts calling the seam itself, those rows quietly become lies (a
/// per-runner application graded by an `na` cell that says there isn't one) —
/// the runner-bypass class returning through the door the ADR closed. This turns
/// that into a diff-time failure naming the rows that would be affected.
///
/// The comment-blindness matters here more than anywhere: every runner's tail
/// comment NAMES `finalize::finalize_export` while calling nothing, so a scan
/// that counted comments would report the seam applied in five runners today.
#[test]
fn the_export_tail_seam_has_one_caller_and_no_runner_re_applies_it() {
    super::nonvacuity::require_needle(
        &super::nonvacuity::subject_text("src/pipeline/finalize.rs"),
        "src/pipeline/finalize.rs",
        &format!("fn {TAIL_SEAM}"),
        1,
        "The ADR-0028 tail seam was renamed or moved — re-point TAIL_SEAM at it. Grading a \
         seam that no longer exists by that name passes over nothing.",
    );

    // The ledger rows whose `na:` cells REST on the seam being singular, read
    // from the ledger itself rather than hand-listed here — so a row that starts
    // (or stops) depending on the seam is named by the message without anyone
    // remembering to update this test.
    let matrix = load_matrix(RUNNER_MATRIX);
    let seam_rows: Vec<&str> = matrix
        .scenarios
        .iter()
        .filter(|s| {
            s.what
                .as_deref()
                .is_some_and(|w| w.contains("finalize_export"))
        })
        .map(|s| s.id.as_str())
        .collect();
    super::nonvacuity::require_enumerated(
        seam_rows.len(),
        2,
        "scenarios of the runner ledger that cite the finalize_export seam",
        "Those rows are `na` BECAUSE the tail is applied once; if they no longer say so, \
         either the ADR was reversed (then they need per-runner cells again) or the prose \
         drifted away from the mechanism it depends on.",
    );

    let callers = top_level_callers_of(TAIL_SEAM);
    let allowed: HashMap<&str, &str> = TAIL_SEAM_CALLERS.iter().copied().collect();
    for (dispatcher, _) in TAIL_SEAM_CALLERS {
        assert!(
            callers.contains_key(*dispatcher),
            "`{dispatcher}` no longer calls {TAIL_SEAM} — the export tail is applied nowhere \
             (or somewhere this guard cannot see). Found callers: {:?}",
            callers.keys().collect::<Vec<_>>()
        );
    }

    let loops = commit_loops();
    super::nonvacuity::require_enumerated(
        loops.len(),
        6,
        "commit loops (top-level fns that drain units) found under src/pipeline",
        "The runners moved, or the scan lost its subject.",
    );
    for (caller, site) in &callers {
        if allowed.contains_key(caller.as_str()) {
            continue;
        }
        let runner = if loops.contains_key(caller.as_str()) {
            format!(
                " `{caller}` is a COMMIT LOOP: this is the runner-bypass class returning — \
                 the tail re-applied per runner, which is what ADR-0028 removed and what \
                 rows [{}] now describe as shared-seam `na` cells.",
                seam_rows.join(", ")
            )
        } else {
            String::new()
        };
        panic!(
            "{TAIL_SEAM} is called from `{caller}` ({site}), which is not an approved seam \
             caller.{runner} If a second dispatcher genuinely needs the tail, add it to \
             TAIL_SEAM_CALLERS with its reason; if a runner needs a feature the seam does not \
             give it, that feature is per-runner again and rows [{}] of {RUNNER_MATRIX} need \
             real cells instead of `na: shared seam`.",
            seam_rows.join(", ")
        );
    }
}

/// The text of the `fn`/`const` item whose header is `lines[line]`, up to its closing line.
fn item_text(lines: &[&str], line: usize) -> String {
    let head = lines[line];
    let indent = head.len() - head.trim_start().len();
    let is_fn = head.contains("fn ");
    let mut out = String::new();
    for (k, l) in lines[line..].iter().enumerate() {
        out.push_str(l);
        out.push('\n');
        let at_indent = l.len() - l.trim_start().len() == indent;
        let closes = if is_fn {
            at_indent && l.trim() == "}"
        } else {
            l.trim_end().ends_with(';') && (at_indent || k == 0)
        };
        if closes {
            break;
        }
    }
    out
}

/// Every `fn`/`const` item in `text`, by name → its text (first definition wins).
fn items_in(text: &str) -> HashMap<String, String> {
    let lines: Vec<&str> = text.lines().collect();
    let mut items = HashMap::new();
    for (i, l) in lines.iter().enumerate() {
        let mut rest = l.trim_start();
        for prefix in ["pub(crate) ", "pub(super) ", "pub ", "async ", "unsafe "] {
            if let Some(r) = rest.strip_prefix(prefix) {
                rest = r;
            }
        }
        let Some(rest) = rest
            .strip_prefix("fn ")
            .or_else(|| rest.strip_prefix("const "))
        else {
            continue;
        };
        let name: String = rest
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        if !name.is_empty() {
            items.entry(name).or_insert_with(|| item_text(&lines, i));
        }
    }
    items
}

/// One `fn`/`const` item of the tree: its text and its index among every item this process parsed.
pub(super) struct Item {
    pub(super) text: String,
    pub(super) id: usize,
}

/// The items of `text` keyed by name, each numbered from the process-wide item counter.
fn numbered_items(text: &str) -> HashMap<String, Item> {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    items_in(text)
        .into_iter()
        .map(|(name, text)| {
            let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            (name, Item { text, id })
        })
        .collect()
}

/// Every `fn`/`const` under tests/common, the shared harness a cell's body may reach; by name, the first definition in path order wins.
fn shared_harness_items() -> &'static HashMap<String, Item> {
    static ITEMS: std::sync::OnceLock<HashMap<String, Item>> = std::sync::OnceLock::new();
    ITEMS.get_or_init(|| {
        let mut items = HashMap::new();
        for p in super::source_tree::files("tests/common", "rs") {
            for (k, v) in numbered_items(super::source_tree::text(p).unwrap_or_default()) {
                items.entry(k).or_insert(v);
            }
        }
        items
    })
}

/// Every name of `item` that some file of [`tree_items`] or the shared harness defines, in the order they appear; split once per item.
fn named_refs(item: &'static Item) -> &'static [&'static str] {
    static ALL: std::sync::OnceLock<HashSet<&'static str>> = std::sync::OnceLock::new();
    static REFS: std::sync::OnceLock<std::sync::Mutex<HashMap<usize, &'static [&'static str]>>> =
        std::sync::OnceLock::new();
    let all = ALL.get_or_init(|| {
        tree_items()
            .iter()
            .chain([shared_harness_items()])
            .flat_map(HashMap::keys)
            .map(String::as_str)
            .collect()
    });
    let mut refs = REFS
        .get_or_init(std::sync::Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    refs.entry(item.id).or_insert_with(|| {
        let found: Vec<&'static str> = item
            .text
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .filter(|ident| all.contains(ident))
            .collect();
        Box::leak(found.into_boxed_slice())
    })
}

/// The names in `item` that resolve from the file `file` of [`tree_items`], in the order they appear; computed once per file and item.
fn resolved_refs(file: usize, item: &'static Item) -> &'static [&'static str] {
    type Refs = HashMap<(usize, usize), &'static [&'static str]>;
    static REFS: std::sync::OnceLock<std::sync::Mutex<Refs>> = std::sync::OnceLock::new();
    let named = named_refs(item);
    let mut refs = REFS
        .get_or_init(std::sync::Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    refs.entry((file, item.id)).or_insert_with(|| {
        let (items, shared) = (&tree_items()[file], shared_harness_items());
        let found: Vec<&'static str> = named
            .iter()
            .copied()
            .filter(|ident| items.contains_key(*ident) || shared.contains_key(*ident))
            .collect();
        Box::leak(found.into_boxed_slice())
    })
}

/// The items a cited test reaches by name, transitively, in the order [`test_closure`] concatenates them.
pub(super) fn closure_items(name: &str) -> Option<Vec<&'static Item>> {
    let file = tree_items()
        .iter()
        .position(|items| items.contains_key(name))?;
    let (items, shared) = (&tree_items()[file], shared_harness_items());
    let lookup = |n: &str| items.get(n).or_else(|| shared.get(n));
    let (mut seen, mut todo, mut out) = (HashSet::new(), vec![name], Vec::new());
    while let Some(n) = todo.pop() {
        if !seen.insert(n) {
            continue;
        }
        let Some(item) = lookup(n) else { continue };
        out.push(item);
        todo.extend(
            resolved_refs(file, item)
                .iter()
                .copied()
                .filter(|ident| !seen.contains(ident)),
        );
    }
    Some(out)
}

/// The cited test's body plus every `fn`/`const` it reaches by name, transitively: in its own file, else in tests/common (the shared harness).
pub(super) fn test_closure(name: &str) -> Option<String> {
    closure_items(name).map(|items| items.iter().map(|item| item.text.as_str()).collect())
}

/// The items of every `.rs` file under src/ and tests/, parsed once per process in walk order.
fn tree_items() -> &'static [HashMap<String, Item>] {
    static FILES: std::sync::OnceLock<Vec<HashMap<String, Item>>> = std::sync::OnceLock::new();
    FILES.get_or_init(|| {
        let mut out = Vec::new();
        let mut stack = vec![
            repo_root().join("src"),
            repo_root().join("crates"),
            repo_root().join("tests"),
        ];
        while let Some(dir) = stack.pop() {
            for p in std::fs::read_dir(&dir)
                .into_iter()
                .flatten()
                .flatten()
                .map(|e| e.path())
            {
                if p.is_dir() {
                    stack.push(p);
                } else if p.extension().is_some_and(|x| x == "rs") {
                    out.push(numbered_items(
                        super::source_tree::text(&p).unwrap_or_default(),
                    ));
                }
            }
        }
        out
    })
}

const SABOTAGE_MATRIX: &str = "docs/sabotage-matrix.yaml";
const REFUSAL_ROW: &str = "refusal_";
/// The one entry point of a `refusal_*` cell: refuse, again, each named remedy, one wrong remedy.
const REFUSAL_WALK: &str = "refuses_twice_and_walks_out(";

/// The `refusal` and `busy` codes of the generated registry (docs/reference/errors.md, written by `rivet schema errors`): each is a stop with a walk out.
fn registry_refusal_codes() -> std::collections::BTreeSet<String> {
    let text = std::fs::read_to_string(repo_root().join("docs/reference/errors.md"))
        .expect("docs/reference/errors.md");
    text.lines()
        .filter_map(|l| {
            let cols: Vec<&str> = l.split('|').map(str::trim).collect();
            let code = cols.get(1)?.strip_prefix("`RIVET_")?.strip_suffix('`')?;
            matches!(cols.get(2), Some(&("refusal" | "busy"))).then(|| format!("RIVET_{code}"))
        })
        .collect()
}

/// The registry code a `refusal_*` row walks: the one its id names, or for a row split by scenario its `code:`, which its id must start with.
fn refusal_row_code(id: &str, code: Option<&serde_yaml_ng::Value>) -> Option<String> {
    let named = id.strip_prefix(REFUSAL_ROW)?;
    let Some(code) = code else {
        return Some(format!("RIVET_{}", named.to_uppercase()));
    };
    let code = code
        .as_str()
        .unwrap_or_else(|| panic!("{SABOTAGE_MATRIX} {id}: `code:` is not one registry code"));
    let stem = code
        .strip_prefix("RIVET_")
        .map(str::to_lowercase)
        .unwrap_or_default();
    assert!(
        named.starts_with(&format!("{stem}_")),
        "{SABOTAGE_MATRIX} {id}: a row split by scenario is named `refusal_<its code>_<scenario>`, and `{code}` is not its code"
    );
    Some(code.to_string())
}

/// The registry codes the `refusal_*` rows of the sabotage matrix name.
pub(super) fn sabotage_refusal_row_codes() -> std::collections::BTreeSet<String> {
    load_matrix(SABOTAGE_MATRIX)
        .scenarios
        .iter()
        .filter_map(|s| refusal_row_code(&s.id, s.code.as_ref()))
        .collect()
}

/// Why the `refusal_*` rows and the registry's refusal codes are not one to one, else empty.
fn refusal_rows_vs_registry(
    rows: &std::collections::BTreeSet<String>,
    codes: &std::collections::BTreeSet<String>,
) -> Vec<String> {
    let unwalked = codes
        .difference(rows)
        .map(|c| format!("{c} is a refusal of the registry with no `refusal_*` row"));
    let stale = rows
        .difference(codes)
        .map(|c| format!("a `refusal_*` row names {c}, which is not a refusal of the registry"));
    unwalked.chain(stale).collect()
}

/// Every refusal the registry can give has a sabotage row, and no row names a code that is gone.
#[test]
fn sabotage_matrix_has_one_refusal_row_per_registry_refusal_code() {
    let codes = registry_refusal_codes();
    assert!(
        codes.len() >= 20,
        "read only {} refusal codes from docs/reference/errors.md — the parse is broken",
        codes.len()
    );
    let off = refusal_rows_vs_registry(&sabotage_refusal_row_codes(), &codes);
    assert!(off.is_empty(), "{SABOTAGE_MATRIX}:\n  {}", off.join("\n  "));
}

/// Why a `refusal_*` cell's test (its closure `body`) does not walk out of `code`, else `None`.
fn not_a_refusal_walk(body: &str, code: &str) -> Option<String> {
    if !body.contains(REFUSAL_WALK) {
        return Some(format!("never reaches `{REFUSAL_WALK}`"));
    }
    (!body.contains(&format!("\"{code}\""))).then(|| format!("never names \"{code}\""))
}

/// A `refusal_*` cell cites a test that walks out of the row's own code through the one entry point.
#[test]
fn sabotage_refusal_cells_walk_out_of_the_code_their_row_names() {
    let matrix = load_matrix(SABOTAGE_MATRIX);
    let mut graded = 0;
    for sc in &matrix.scenarios {
        let Some(code) = refusal_row_code(&sc.id, sc.code.as_ref()) else {
            continue;
        };
        for (col, cell) in sc.resolved_cells(&matrix.engines, SABOTAGE_MATRIX) {
            let Some(test) = &cell.test else { continue };
            let body = test_closure(test)
                .unwrap_or_else(|| panic!("{}.{col}: no `fn {test}` under src/ or tests/", sc.id));
            graded += 1;
            if let Some(why) = not_a_refusal_walk(&body, &code) {
                panic!(
                    "{SABOTAGE_MATRIX} {}.{col} cites `{test}`, which {why}",
                    sc.id
                );
            }
        }
    }
    assert!(
        graded >= 20,
        "graded only {graded} refusal cells — the matrix or the parse is broken"
    );
}

#[test]
fn a_refusal_row_set_that_misses_or_invents_a_code_is_reported() {
    let set = |v: &[&str]| v.iter().map(|s| s.to_string()).collect();
    let codes = set(&["RIVET_STATE_SCHEMA_NEWER", "RIVET_STATE_RUN_IN_PROGRESS"]);
    assert!(refusal_rows_vs_registry(&codes, &codes).is_empty());
    assert_eq!(
        refusal_rows_vs_registry(&set(&["RIVET_STATE_SCHEMA_NEWER", "RIVET_GONE"]), &codes),
        vec![
            "RIVET_STATE_RUN_IN_PROGRESS is a refusal of the registry with no `refusal_*` row",
            "a `refusal_*` row names RIVET_GONE, which is not a refusal of the registry",
        ]
    );
    assert_eq!(
        refusal_row_code("refusal_state_schema_newer", None).as_deref(),
        Some("RIVET_STATE_SCHEMA_NEWER")
    );
    assert_eq!(refusal_row_code("corrupt_part_removed", None), None);
    let split = serde_yaml_ng::Value::from("RIVET_SOURCE_CDC_UNDECODABLE");
    assert_eq!(
        refusal_row_code(
            "refusal_source_cdc_undecodable_after_an_alter",
            Some(&split)
        )
        .as_deref(),
        Some("RIVET_SOURCE_CDC_UNDECODABLE")
    );
    let wrong = std::panic::catch_unwind(|| {
        refusal_row_code("refusal_state_schema_newer_twice", Some(&split))
    });
    assert!(
        wrong.is_err(),
        "a split row's `code:` is the code its id starts with"
    );
}

/// A cell whose walk lives in tests/common (one body for every engine) is followed there.
#[test]
fn a_cited_test_reaches_the_shared_harness_body_it_calls() {
    let body = test_closure(
        "pg_table_removed_from_tables_and_put_back_is_refused_until_rebaselined_postgres",
    )
    .expect("the table-rejoined cell exists");
    assert_eq!(
        not_a_refusal_walk(&body, "RIVET_STATE_CDC_TABLE_REJOINED"),
        None
    );
}

#[test]
fn a_refusal_cell_that_skips_the_walk_or_walks_another_code_is_reported() {
    let walk = "rig.refuses_twice_and_walks_out(&[\"run\"], Refused::by_code(\"RIVET_STATE_SCHEMA_NEWER\", 5))";
    assert_eq!(not_a_refusal_walk(walk, "RIVET_STATE_SCHEMA_NEWER"), None);
    assert_eq!(
        not_a_refusal_walk(walk, "RIVET_STATE_RUN_IN_PROGRESS").as_deref(),
        Some("never names \"RIVET_STATE_RUN_IN_PROGRESS\"")
    );
    assert_eq!(
        not_a_refusal_walk(
            &walk.replace("_and_walks_out", "_then"),
            "RIVET_STATE_SCHEMA_NEWER"
        )
        .as_deref(),
        Some("never reaches `refuses_twice_and_walks_out(`")
    );
}
