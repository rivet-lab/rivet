//! The scenario registry: one declaration per matrix row, its body a Rust path (design rule 18, second source).

use crate::csv::CsvPromise;
use rivet::cli_for_tests::Leaf;
use rivet::config::capability::{Capability, EngineCapabilities as _};
use rivet::config::load::LoadTargetKind;
use rivet::config::{DestinationType, ExportMode, SourceType};
use rivet::error::{Code, ErrorKind, codes};
use rivet::load::LoadMode;
use rivet::types::target::ExportTarget;

macro_rules! define_matrix {
    ($($variant:ident => { slug: $slug:literal, header: $header:literal };)+) => {
        /// A matrix whose rows are scenario bodies.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub enum Matrix {
            $($variant),+
        }

        impl Matrix {
            /// Every matrix, in report order.
            pub const ALL: &'static [Matrix] = &[$(Matrix::$variant),+];

            /// The matrix's name in the generator's input and in its file name.
            pub const fn slug(self) -> &'static str {
                match self {
                    $(Matrix::$variant => $slug),+
                }
            }

            /// The comment block that opens the matrix file.
            pub const fn header(self) -> &'static str {
                match self {
                    $(Matrix::$variant => $header),+
                }
            }
        }
    };
}

define_matrix! {
    FailLoud => {
        slug: "fail-loud",
        header: "# Fail-loud matrix: one row per condition that must stop loudly, never silently, with the registered code it raises.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# A row is a condition and its test bodies; `code:` names the registered codes the condition raises. Every refusal, integrity and internal code of `codes::ALL`\n# has at least one row (tests/offline/scenario_matrix_guard.rs). Columns = `SourceType::ALL`; a row whose body takes a `SourceType` has a cell per column.\n# The sparse range plan and the unusable keyset key are graded by the guard_* rows of docs/chunking-matrix.yaml.\n\n"
    };
    PoolSplit => {
        slug: "pool-split",
        header: "# Pool-split coverage matrix: `apply --pool --split` cuts the giant export's key span into range sub-exports (#167); each unit runs through the chunked or keyset runner.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# Columns = `SourceType::ALL`. A live row `needs:` range_split and has a cell per engine the capability seam does not refuse, read back from the run-unique manifests;\n# a row that runs once grades the split seams offline and reads no live source. Incremental and CDC exports are never split.\n# Scope: the range rows grow the source between crash and resume, so a re-sample in place of the persisted partition fails them; the keyset rows do not isolate that\n# reconstruct mutant (the single keyset runner has only panic hooks, so no completed unit survives to misalign), which rests on the `reconstruct_*` rows.\n\n"
    };
    Chunking => {
        slug: "chunking",
        header: "# Chunking behaviour coverage matrix: what the chunking planner (crates/rivet-plan/src/plan/build.rs::resolve_chunked_strategy, crates/rivet-pipeline/src/pipeline/chunked/detect.rs) and the\n# keyset runners must do, mapped to the test that fixes it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# Columns = `SourceType::ALL`. A per-engine row has one test per engine the capability seam does not refuse for what it `needs:`, named `<stem>_<engine>`;\n# where the engines share one live body, those tests are generated into its file.\n# A row that runs once names one test and claims only what it asserts: a fact of one engine, a shared offline test, per-engine tests that grade different\n# things, or per-engine tests whose names share no stem. Such rows are not engine-complete: a new engine does not force a test for them.\n# This file exists because range chunking divides the KEY SPAN, not the row count, and the sparse-key guard shipped with no engine-level test (3428 near-empty\n# windows on a 520k-row table, 31 minutes over a tunnel).\n\n"
    };
    Cdc => {
        slug: "cdc",
        header: "# CDC behaviour matrix: what a `mode: cdc` run must do, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# Columns = `SourceType::ALL`. A per-engine row has one test per engine the capability seam does not refuse for what it `needs:`, named `<engine>_<stem>` or\n# `<stem>_<engine>`.\n# A row that runs once names one test and claims only what it asserts: a fact of one engine, or per-engine tests that do not all exist or grade different\n# things. Such rows are not engine-complete: a new engine does not force a test for them.\n\n"
    };
    CliFlag => {
        slug: "cli-flag",
        header: "# Export-strategy flag matrix: what the read-strategy flags and the strategy decisions of init, plan and run do, mapped to the test that fixes it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# A `kind: flag` row is keyed by its `--flag` (`flag:` in its declaration) and compared with the clap tree (tests/offline/cli_flag_matrix_guard.rs).\n# GOLDEN rows seed clean hand-authored shapes; GARBAGE rows seed an anonymized field shape. src/init/catalog_replay.rs replays init's pure strategy decision over\n# src/init/fixtures/hostile_catalog.json (schema and statistics, no rows); tests/live/chunking_stand.rs runs the flags through the binary on the docker databases.\n#\n# Columns = `SourceType::ALL`. A per-engine row has one test per engine the capability seam does not refuse for what it `needs:`, named `<stem>_<engine>`.\n# A row that runs once names one test and claims only what it asserts: such rows are not engine-complete, so a new engine does not force a test for them.\n\n"
    };
    CliSurface => {
        slug: "cli-surface",
        header: "# CLI surface matrix: a contract every command with the flag honours, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# Columns = `Leaf::ALL` of src/cli/roles.rs, the leaves of the clap tree. The rows that say `Every command` sweep the leaves whose clap arguments hold the flag,\n# so a new command, or a new flag on one, is graded with no edit here. The other rows each name one narrower test.\n\n"
    };
    LoadMode => {
        slug: "load-mode",
        header: "# Load-mode matrix: how `rivet load` and `rivet compact` write to the warehouse, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# Columns = `LoadMode::ALL` (crates/rivet-load/src/load_settings.rs). Most load modes have their own write contract, so every row runs once: it opens with the modes its subject serves\n# (`Every mode` for a shared seam), names one test and claims only what it asserts. A new load mode, engine or warehouse does not force a row.\n\n"
    };
    Destination => {
        slug: "destination",
        header: "# Destination-backend correctness matrix: one row per scenario body that grades the destination dimension.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# Columns = `DestinationType::ALL`. A row that runs once says so in its declaration and carries one `cell:`.\n# That an export lands whole in GCS and in S3 is graded per source engine by docs/cross-config-matrix.yaml (dest_gcs, dest_s3).\n\n"
    };
    UrlSafety => {
        slug: "url-safety",
        header: "# URL and credential safety matrix: a password in a connection string survives the parse and reaches no output, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# A row that says every engine sweeps `SourceType::ALL` inside its one test. A row with an engine in its id grades that engine's own parser or server.\n# A row that runs once claims only what its test asserts: such rows are not engine-complete, so a new engine does not force a test for them.\n\n"
    };
    OperatorContract => {
        slug: "operator-contract",
        header: "# Operator-contract matrix: what rivet's exit codes, refusal texts and advice commands promise an operator, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# The rows come from the CLI sweeps by hand that began on 2026-10-07; `RESULTS n` is the finding's number there.\n# Columns = `SourceType::ALL`. A per-engine row has one test per engine the capability seam does not refuse for what it `needs:`, named `<stem>_<engine>`; where an\n# engine meets the condition in its own way, its arm of the shared body asserts what is true there. A `gap:` cell names a test or a stand that is still missing.\n# A row that runs once names one test and claims only what it asserts: such rows are not engine-complete, so a new engine does not force a test for them.\n\n"
    };
    ModeTransition => {
        slug: "mode-transition",
        header: "# Mode-transition matrix (ADR-0033): what an export inherits from its previous mode, table, checkpoint or partitions, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `ModeClass::ALL`, `VerdictKind::ALL` and `Scenario::ALL` of tests/scenarios/src).\n#\n# A switch ends in a full pass (no cursor was stored), a continuation (same cursor identity) or a loud refusal (another identity). A cell runs the first stage, adds or changes\n# source rows, restages the same export and reads what that run delivered; a refusal writes nothing and at least one remedy it names is then walked; a row that says `twice` asks for it twice.\n# Columns = `SourceType::ALL`. MongoDB has no `chunked` or `incremental` mode; where its `resume: true` paging meets the condition, its arm of the shared body grades that.\n# A row that runs once names one test on one engine, and says why the others have no cell.\n# A `switch_*` row is an ordered pair of two classes of `ModeClass::ALL` a config can name (tests/scenarios/src/transition.rs); three pairs are the rows full_then_incremental,\n# keyset_then_incremental_same_key and keyset_checkpoint_then_incremental_same_key. A `resume_over_*` row is a verdict of `VerdictKind::ALL`: its cell runs `--resume` for every\n# class its engine has. Every other row is a scenario.\n\n"
    };
    Resilience => {
        slug: "resilience",
        header: "# Resilience matrix: what a crash, an outage or a repeated run may leave and lose, over the batch exports and the faults every export shares, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `UnitPhase::ALL` and `Scenario::ALL` of tests/scenarios/src).\n#\n# Columns = `SourceType::ALL`. A `batch_crash_*` row is a phase of `UnitPhase::ALL` (tests/scenarios/src/crash.rs): `holds:` lists the guarantees its body declares and each cell cites the one\n# the phase stands for. An engine column is that engine's default runner, `runners:` holds the others with crash cells, named `<engine>_<runner>`; a runner the capability seam refuses\n# on its engine, or whose run never reaches the phase, has no cell. The live cells are tests/live/resilience_batch_crash.rs.\n# Every other row is a scenario. A per-engine row has one test per engine the capability seam does not refuse for what it `needs:`; a `gap:` cell names a test that is still missing.\n# A row that runs once names one test and claims only what it asserts: such rows are not engine-complete, so a new engine does not force a test for them.\n# The CDC side is docs/cdc-matrix.yaml. The faults are injected by crates/rivet-core/src/test_hook.rs.\n\n"
    };
    Sabotage => {
        slug: "sabotage",
        header: "# Sabotage matrix: a deliberate failure, after which a run delivers the source or stops loudly and its named remedy leads there, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `TABLE_ROLES`, `Leaf::ALL` and `Scenario::ALL` of tests/scenarios/src).\n#\n# After every scenario the only acceptable outcomes are (a) exit 0 with the destination equal to the source, graded by the default oracle at the rig's seam, or (b) a refusal that repeats and whose\n# named remedy leads to (a). Exit 0 over wrong data and a refusal nothing leads out of are findings.\n# Columns = `SourceType::ALL`. A per-engine row has one test per engine the capability seam does not refuse for what it `needs:`, named `<stem>_<engine>`; where an engine meets the condition in its\n# own way, its arm of the shared body asserts what is true there. A `gap:` cell names a test or a stand that is still missing.\n# A row that runs once names one test and claims only what it asserts: such rows are not engine-complete, so a new engine does not force a test for them.\n#\n# Row families:\n#   code: rows      every `refusal` and `busy` code of `codes::ALL` is named by a row (tests/offline/scenario_matrix_guard.rs). A test enters through `Rig::refuses_twice_and_walks_out`: refuse, refuse\n#                   again, each remedy the text names, and one wrong remedy, which must refuse or deliver, never exit 0 over wrong data. A refusal other tests already assert but nobody walks is a `gap:`.\n#   corrupt_<what>  damage to what a run reads about itself: the manifest, marker and parts of a complete export, the chunk_run and chunk_task rows and committed parts of an unfinished range run, the\n#                   stored cursor. A `*_resume` row continues the same damage with `rivet run --resume`.\n#   takeaway_<what> a resource taken away while the run is alive. The run delivers or fails loudly, so does every run while the resource is away, and with it back a run delivers the source.\n#   beside_<pair>   two processes on one export; each ends with exit 0 or a refusal by its code, and a run then delivers the source.\n#   kill_<runner>   the process killed at each named point of a runner (`RIVET_TEST_PANIC_AT`); in `kill_then_source_*` rows the source moves on before the recovery.\n#   edit_<what>     a config edited between two runs with no reset.\n#   versions_<how>  the previous release (`RIVET_PREV_RELEASE_BIN`) and this build on one state and one prefix; a cell records a skip when the variable is unset.\n#   exhaust_, ddl_, hostile_, clock_  a resource that runs out, the table changed under a live run, values a naive reader mangles, a state dated ahead of the host clock.\n#   lost_<table>    derived from `TABLE_ROLES`: every row of one state table gone between two runs (tests/scenarios/src/sabotage.rs).\n#   around_<change>  derived from `Change::ALL`: what moves in the source, the delivered files or the warehouse table at each moment of a run and its load (tests/scenarios/src/around.rs).\n#   beside_<command>  derived from `Leaf::ALL` for each command no other `beside_*` row walks.\n#   sigkill_, graceful_, dead_owner_  a run stopped by a signal at a point the test can see, and a lease whose owner cannot be seen dead (tests/live/live_sabotage_ops.rs).\n#\n# Elsewhere: a crash at each phase is docs/resilience-matrix.yaml and docs/cdc-matrix.yaml; an edited mode, key, table, schema or source URL is docs/mode-transition-matrix.yaml.\n# Every pair of a phase and a runner is a `batch_crash_*` row of docs/resilience-matrix.yaml.\n\n"
    };
    CrossConfig => {
        slug: "cross-config",
        header: "# Cross-config matrix: a config option or an entry point, and the test that grades it on each engine.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `FIELDS` of tests/scenarios/src/config_field.rs and `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# Columns = `SourceType::ALL`. A per-engine row has one test per engine the capability seam does not refuse for what it `needs:`, named `<stem>_<engine>`.\n# A row that runs once names one test and claims only what it asserts: such rows are not engine-complete, so a new engine does not force a test for them.\n# `mode:` values are graded by docs/chunking-matrix.yaml (incremental_cursor), docs/cli-flag-matrix.yaml (time_window) and docs/cdc-matrix.yaml; `parallel:` over a MongoDB `_id` by docs/chunking-matrix.yaml; the types a Parquet file holds by docs/type-fidelity-matrix.yaml.\n# A `Struct.property` row is a leaf property of the schema `rivet schema config` prints (tests/scenarios/src/config_field.rs), and names a test that fails when rivet does not read the field; a property without a row is red.\n# The fields only Snowflake, BigQuery or Secret Manager read are held by a config test: it shows that the value reaches the load or the source, not what the cloud does with it.\n\n"
    };
    TypeFidelity => {
        slug: "type-fidelity",
        header: "# Type-fidelity matrix: a source column's value and type survive a batch export to Parquet, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `CommonKind::ALL` and `Scenario::ALL` of tests/scenarios/src).\n#\n# Columns = `SourceType::ALL`. A `type_*` row with `reads:` is a kind of `CommonKind::ALL` (tests/scenarios/src/kind.rs) and has a cell per engine whose type table reads a column as that kind;\n# an absent engine has no native type of the kind. MongoDB has no typed column: a value rides inside the extended-JSON `document`, graded by the `mongo_*` rows.\n# Every other row runs once: it names one test and claims only what it asserts, so a new engine does not force a test for it.\n# `oracle:` is the strength of the cell's reader: `independent` reads source and Parquet with something other than rivet's decoder.\n# The CDC side is docs/cdc-type-fidelity-matrix.yaml; which native type an engine maps to which kind is docs/type-capability-matrix.yaml.\n\n"
    };
    CdcTypeFidelity => {
        slug: "cdc-type-fidelity",
        header: "# CDC type-fidelity matrix: a source column's value and type survive the change stream to Parquet, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `CommonKind::ALL` and `Scenario::ALL` of tests/scenarios/src).\n#\n# Columns = `SourceType::ALL`. A `type_*` row with `reads:` is a kind of `CommonKind::ALL` and has a cell per engine whose change stream captures a column of that kind\n# (`EngineTypes::cdc_common_kinds`): an absent engine has no such type or its stream refuses it. One test per engine captures a column of every row of\n# docs/type-capability-matrix.yaml and goes red when a kind has none (tests/live/live_cdc_type_parity.rs), the rows of no common kind included: BIGINT UNSIGNED, enum, list, money and network address. MongoDB has no typed column: see `cdc_type_fidelity`.\n# Every other row runs once: it names one test and claims only what it asserts. A `RivetType` that is no common kind has a row of its own name.\n# A cell names in `known_defect:` the native types docs/type-capability-matrix.yaml marks; none is marked now.\n# `oracle:` is the strength of the cell's reader: `independent` reads outside rivet's decoder, `fail_loud` asserts a coded refusal.\n\n"
    };
    CsvFidelity => {
        slug: "csv-fidelity",
        header: "# CSV-fidelity matrix: what a CSV part holds of a value, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `CommonKind::ALL` and `Scenario::ALL` of tests/scenarios/src).\n#\n# Columns = `CsvPromise::ALL` (tests/scenarios/src/csv.rs): `no_silent_loss`, a value is its exact text and never an empty cell; `no_corruption_on_escape`, a comma, quote or line\n# break inside a value leaves the neighbouring columns and rows in place. A `type_*` row with `reads:` is a kind of `CommonKind::ALL`; one test per column writes a column\n# of every kind through an exhaustive match (crates/rivet-delivery/src/format/csv_kinds.rs), so a new kind does not compile without its CSV text.\n# Every other row runs once: it names one test and claims only what it asserts. The expected text is written by hand or read back by DuckDB or the `csv` crate, never rendered\n# by the writer under test. The CDC sink builds its CSV parts through the same `Format::create_writer` as the batch sink, so it has no rows of its own rendering.\n\n"
    };
    LoadSpec => {
        slug: "load-spec",
        header: "# Load-spec matrix (ADR-0034): the partition, the clustering and the ownership of the table `rivet load` writes, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `PartitionBy::ALL`, `CommonKind::ALL` and `Scenario::ALL` of tests/scenarios/src).\n#\n# Columns = `LoadTargetKind::ALL`. A `partition_*` row is a form of a `partition:` block (tests/scenarios/src/partition.rs), the column form once per kind of `CommonKind::ALL`.\n# One test resolves every form on every load target over every kind, `Granularity::ALL` and `LoadMode::ALL`, and compares the SQL with text written by hand or asks for the coded refusal\n# (src/load_tests/partition.rs): a new form, kind or granularity does not compile without its answer. It reads the SQL text; what lands is graded by the `*_lands_*` rows.\n# Every other row runs once: it opens with the warehouse it is about, names one test and claims only what it asserts. The BigQuery live tests skip without an account.\n\n"
    };
    WarehouseLoad => {
        slug: "warehouse-load",
        header: "# Warehouse-load matrix: a warehouse reads a column off rivet's Parquet file as the type rivet says it reads, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `CommonKind::ALL` and `Scenario::ALL` of tests/scenarios/src).\n#\n# Columns = `ExportTarget::ALL`. A `type_*` row with `reads:` is a kind of `CommonKind::ALL` and has a cell per warehouse whose `TargetOutcome` for it is not `Refused`\n# (tests/scenarios/src/kind.rs). One test per warehouse loads a PostgreSQL column of every such kind and compares the type the warehouse read with\n# `rivet check --target`; it goes red when a kind has no column. The BigQuery and Snowflake tests skip without an account.\n# Every other row runs once: it names one test and claims only what it asserts, so a new warehouse does not force a test for it.\n# This grades the plain load of each warehouse, not `rivet load`, which declares the schema (docs/type-capability-matrix.yaml).\n\n"
    };
    SourceConformance => {
        slug: "source-conformance",
        header: "# Source conformance matrix: every method of the `Source` and `Catalog` traits, called directly on a live source, mapped to the test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `SourceMethod::ALL` of tests/scenarios/src/source_method.rs).\n#\n# Columns = `SourceType::ALL`. A row is a method; `Source::catalog` lends the `Catalog` whose methods have rows of their own. The live cells call through a source that implements both\n# traits from the same list and records each call (tests/live/live_source_conformance.rs): a method added to a trait, which has no default body, does not compile there before it has\n# a row, and a cell that never calls its method is red. What an engine answers in its own way is an arm of the shared body.\n\n"
    };
    Fuzz => {
        slug: "fuzz",
        header: "# Fuzz matrix: the parsers of untrusted input rivet owns, each mapped to the cargo-fuzz target that feeds it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `FuzzTarget::ALL` and `UNFUZZED` of tests/scenarios/src/fuzz.rs).\n#\n# Columns = `SourceType::ALL`. A target reads bytes and never a server, so every row runs once and opens with the engines whose input it is. A `test:` names the entry fn of src/fuzz.rs,\n# which is also the binary of fuzz/fuzz_targets the nightly job runs (.github/workflows/fuzz.yml); an entry fn, a binary or a job without a row is red. A parser named with no target is a gap.\n# Input a driver crate decodes, or a JSON field read through a checked getter, has no row: no parser of rivet reads it.\n\n"
    };
    CdcCliSurface => {
        slug: "cdc-cli-surface",
        header: "# CDC command matrix: every flag of `rivet cdc`, mapped to the live test whose command line holds it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `CdcFlag::ALL` of tests/scenarios/src/cdc_flag.rs).\n#\n# Columns = `SourceType::ALL`. A row is a flag of the clap tree (tests/offline/scenario_matrix_guard.rs compares the two). A cell drives `rivet cdc` on its engine\n# (tests/live/live_cdc_cli_surface.rs) and is red when a flag it stands for was in no command line of it. A row with `only:` is an option of one engine's stream and has that engine's cell only:\n# the command accepts the option on every other engine and does not read it. The same stream through a config is docs/cdc-matrix.yaml.\n\n"
    };
    CdcAxis => {
        slug: "cdc-axis",
        header: "# CDC axis matrix: every field of a config's `cdc:` block, every crash point of a stream and every promise about its records, mapped to the live test that grades it.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `CdcField::ALL`, `CdcHook::ALL`, `CdcPromise::ALL` and `ELSEWHERE` of tests/scenarios/src/cdc_axis.rs).\n#\n# Columns = `SourceType::ALL`. The fields are those of the config's JSON schema and the crash points those the product calls (tests/offline/scenario_matrix_guard.rs compares both).\n# A cell drives one stream by its config (tests/live/live_cdc_axis.rs); the rig oracle also grades every run of it against the source. A row with `only:` is a field of one engine's stream.\n\n"
    };
}

/// What a row varies over, read off its body: nothing, or the columns of a product enum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Axis {
    Once,
    Destination,
    Source,
    Command,
    LoadMode,
    Target,
    CsvPromise,
    LoadTarget,
}

/// One column of a matrix: a variant of the product enum the matrix's axis reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Column {
    Destination(DestinationType),
    Source(SourceType),
    Command(Leaf),
    LoadMode(LoadMode),
    Target(ExportTarget),
    Csv(CsvPromise),
    LoadTarget(LoadTargetKind),
}

impl Column {
    /// The column's name in the generated file.
    pub fn label(self) -> &'static str {
        match self {
            Column::Destination(d) => d.label(),
            Column::Source(s) => s.label(),
            Column::Command(l) => l.path(),
            Column::LoadMode(m) => m.ledger_str(),
            Column::Target(t) => t.label(),
            Column::Csv(p) => p.label(),
            Column::LoadTarget(t) => t.label(),
        }
    }

    /// The `Column` variant's name, as the generated wrapper spells it.
    pub fn kind(self) -> &'static str {
        match self {
            Column::Destination(_) => "Destination",
            Column::Source(_) => "Source",
            Column::Command(_) => "Command",
            Column::LoadMode(_) => "LoadMode",
            Column::Target(_) => "Target",
            Column::Csv(_) => "Csv",
            Column::LoadTarget(_) => "LoadTarget",
        }
    }

    /// The product enum's name and the column's variant, as the generated wrapper spells them.
    pub fn spelling(self) -> (&'static str, String) {
        match self {
            Column::Destination(d) => ("DestinationType", format!("{d:?}")),
            Column::Source(s) => ("SourceType", format!("{s:?}")),
            Column::Command(l) => ("Leaf", format!("{l:?}")),
            Column::LoadMode(m) => ("LoadMode", format!("{m:?}")),
            Column::Target(t) => ("ExportTarget", format!("{t:?}")),
            Column::Csv(p) => ("CsvPromise", format!("{p:?}")),
            Column::LoadTarget(t) => ("LoadTargetKind", format!("{t:?}")),
        }
    }
}

impl Axis {
    /// The generator's name for the shape: a row that runs once, or a row with a cell per column.
    pub const fn kind(self) -> &'static str {
        match self {
            Axis::Once => "once",
            Axis::Destination
            | Axis::Source
            | Axis::Command
            | Axis::LoadMode
            | Axis::Target
            | Axis::CsvPromise
            | Axis::LoadTarget => "columns",
        }
    }

    /// The columns the axis reads from its enum's `ALL`; none for a row that runs once.
    pub fn columns(self) -> Vec<Column> {
        match self {
            Axis::Once => Vec::new(),
            Axis::Destination => DestinationType::ALL
                .iter()
                .copied()
                .map(Column::Destination)
                .collect(),
            Axis::Source => SourceType::ALL
                .iter()
                .copied()
                .map(Column::Source)
                .collect(),
            Axis::Command => Leaf::ALL.iter().copied().map(Column::Command).collect(),
            Axis::LoadMode => LoadMode::ALL
                .iter()
                .copied()
                .map(Column::LoadMode)
                .collect(),
            Axis::Target => ExportTarget::ALL.into_iter().map(Column::Target).collect(),
            Axis::CsvPromise => CsvPromise::ALL.into_iter().map(Column::Csv).collect(),
            Axis::LoadTarget => LoadTargetKind::ALL.map(Column::LoadTarget).to_vec(),
        }
    }
}

/// The matrix's column enum name and its columns, as its file declares them.
pub fn matrix_columns(matrix: Matrix) -> (&'static str, Vec<Column>) {
    match matrix {
        Matrix::CliSurface => ("Leaf", Axis::Command.columns()),
        Matrix::Destination => ("DestinationType", Axis::Destination.columns()),
        Matrix::LoadMode => ("LoadMode", Axis::LoadMode.columns()),
        Matrix::WarehouseLoad => ("ExportTarget", Axis::Target.columns()),
        Matrix::CsvFidelity => ("CsvPromise", Axis::CsvPromise.columns()),
        Matrix::LoadSpec => ("LoadTargetKind", Axis::LoadTarget.columns()),
        Matrix::FailLoud
        | Matrix::PoolSplit
        | Matrix::Chunking
        | Matrix::Cdc
        | Matrix::CliFlag
        | Matrix::UrlSafety
        | Matrix::OperatorContract
        | Matrix::ModeTransition
        | Matrix::Resilience
        | Matrix::Sabotage
        | Matrix::CrossConfig
        | Matrix::TypeFidelity
        | Matrix::CdcTypeFidelity
        | Matrix::SourceConformance
        | Matrix::Fuzz
        | Matrix::CdcCliSurface
        | Matrix::CdcAxis => ("SourceType", Axis::Source.columns()),
    }
}

/// A body in a crate that cannot depend on this one: its source file and its test fn, found by name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct External {
    pub file: &'static str,
    pub test: &'static str,
}

/// One body in a crate that cannot depend on this one, taking the engine: its file, the fn the generated cells call and the stem their names start with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LiveBody {
    pub file: &'static str,
    pub body: &'static str,
    pub stem: &'static str,
}

impl LiveBody {
    /// The name of the generated test of `column`: the stem, then the column's label.
    fn test(self, column: Column) -> String {
        per_column(self.stem, column)
    }

    /// The name of the generated test of `column` where the engine leads: the column's label, then the stem.
    fn test_after_column(self, column: Column) -> String {
        column_first(self.stem, column)
    }
}

/// The test name of `column` under `stem`.
fn per_column(stem: &str, column: Column) -> String {
    format!("{stem}_{}", column.label())
}

/// The test name of `column` under `stem` where the engine leads.
fn column_first(stem: &str, column: Column) -> String {
    format!("{}_{stem}", column.label())
}

/// The body of a row; its variant is the row's axis, so a per-column body on a row that runs once is not writable; `Open` names why no test grades the row yet, `OpenSource` why none does on any engine.
#[derive(Clone, Copy)]
pub enum Body {
    Once(fn()),
    Destination(fn(DestinationType)),
    Source(fn(SourceType)),
    External(External),
    LiveSource(LiveBody),
    LiveSourceFirst(LiveBody),
    /// A live body that takes the engine, then the warehouse of the row.
    LiveInto(LiveBody, ExportTarget),
    Open(&'static str),
    OpenSource(&'static str),
}

/// The outcome of running one cell of a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ran {
    Ran,
    NoSuchCell,
}

impl Body {
    /// The axis the body's variant declares.
    pub const fn axis(self) -> Axis {
        match self {
            Body::Once(_) | Body::External(_) | Body::Open(_) => Axis::Once,
            Body::Destination(_) => Axis::Destination,
            Body::Source(_)
            | Body::LiveSource(_)
            | Body::LiveSourceFirst(_)
            | Body::LiveInto(..)
            | Body::OpenSource(_) => Axis::Source,
        }
    }

    /// Run the body for `column`; a column the axis does not have, or a body that lives elsewhere, runs nothing.
    pub fn run(self, column: Option<Column>) -> Ran {
        match (self, column) {
            (Body::Once(body), None) => {
                body();
                Ran::Ran
            }
            (Body::Destination(body), Some(Column::Destination(d))) => {
                body(d);
                Ran::Ran
            }
            (Body::Source(body), Some(Column::Source(s))) => {
                body(s);
                Ran::Ran
            }
            (
                Body::Once(_)
                | Body::Destination(_)
                | Body::Source(_)
                | Body::External(_)
                | Body::LiveSource(_)
                | Body::LiveSourceFirst(_)
                | Body::LiveInto(..)
                | Body::Open(_)
                | Body::OpenSource(_),
                _,
            ) => Ran::NoSuchCell,
        }
    }
}

/// One cell of a generated row: its column (none for a row that runs once) and the test fn that grades it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cell {
    pub column: Option<Column>,
    pub test: String,
    pub wrapped: bool,
}

/// What a scenario row declares: its matrix, the further matrices that list it, id, the CLI flag it grades, prose, codes, needed capabilities, the engines whose test or stand is still missing, the engines whose cell needs more than the stand, the strength of its reader where the matrix grades one, and body.
#[derive(Clone, Copy)]
pub struct Decl {
    pub matrix: Matrix,
    pub also: &'static [Matrix],
    pub id: &'static str,
    pub flag: Option<&'static str>,
    pub what: &'static str,
    pub codes: &'static [Code],
    pub needs: &'static [Capability],
    pub gaps: &'static [(SourceType, &'static str)],
    pub stands: &'static [(SourceType, &'static str)],
    pub oracle: Option<&'static str>,
    pub body: Body,
}

/// Whether a code owes a row of `matrix`: every refusal, integrity and internal code a fail-loud row, every refusal and busy code, each a stop with a way out, a sabotage row.
pub fn owes_a_row(matrix: Matrix, code: Code) -> bool {
    match code.kind {
        ErrorKind::Refusal => matches!(matrix, Matrix::FailLoud | Matrix::Sabotage),
        ErrorKind::Integrity | ErrorKind::Drift | ErrorKind::Internal => matrix == Matrix::FailLoud,
        ErrorKind::Busy => matrix == Matrix::Sabotage,
        ErrorKind::Usage | ErrorKind::Environment(_) | ErrorKind::Transient => false,
    }
}

/// The ids of the codes of `all` that owe `matrix` a row and that no row of `rows` it counts names: a fail-loud row counts once a test grades it, a sabotage row open too, as a counted gap.
pub fn codes_without_a_row(matrix: Matrix, all: &[Code], rows: &[Decl]) -> Vec<&'static str> {
    all.iter()
        .copied()
        .filter(|c| owes_a_row(matrix, *c))
        .filter(|c| {
            !rows
                .iter()
                .filter(|d| {
                    d.listed_in(matrix) && (matrix == Matrix::Sabotage || d.open().is_none())
                })
                .any(|d| d.codes.iter().any(|named| named.id == c.id))
        })
        .map(|c| c.id)
        .collect()
}

impl Decl {
    /// Whether `matrix` lists the row: its own matrix or one it names in `also:`.
    pub fn listed_in(&self, matrix: Matrix) -> bool {
        self.matrix == matrix || self.also.contains(&matrix)
    }

    /// Whether `needs:` sits on a row that has a `SourceType` column to drop.
    pub const fn needs_have_a_source_axis(&self) -> bool {
        match self.body.axis() {
            Axis::Source => true,
            Axis::Once
            | Axis::Destination
            | Axis::Command
            | Axis::LoadMode
            | Axis::Target
            | Axis::CsvPromise
            | Axis::LoadTarget => self.needs.is_empty(),
        }
    }

    /// The columns of the row's axis whose engine refuses a capability the row needs.
    pub fn refused(&self) -> Vec<Column> {
        self.body
            .axis()
            .columns()
            .into_iter()
            .filter(|column| match column {
                Column::Source(s) => self.needs.iter().any(|&need| s.refusal(need).is_some()),
                Column::Destination(_)
                | Column::Command(_)
                | Column::LoadMode(_)
                | Column::Target(_)
                | Column::Csv(_)
                | Column::LoadTarget(_) => false,
            })
            .collect()
    }

    /// The columns the row owes a test and does not have, each with why: a missing test or stand, never a fact about the engine.
    pub fn open_columns(&self) -> Vec<(Column, &'static str)> {
        if let Body::OpenSource(why) = self.body {
            let refused = self.refused();
            let mut columns = self.body.axis().columns();
            columns.retain(|c| !refused.contains(c));
            return columns.into_iter().map(|c| (c, why)).collect();
        }
        self.gaps
            .iter()
            .map(|&(s, why)| (Column::Source(s), why))
            .collect()
    }

    /// The stand the cell of `column` needs beyond the compose stack, as its ignore reason; none for a cell the stack serves.
    pub fn stand_of(&self, column: Column) -> Option<&'static str> {
        self.stands
            .iter()
            .find(|&&(s, _)| Column::Source(s) == column)
            .map(|&(_, stand)| stand)
    }

    /// Whether every engine under `gaps:` and `stands:` is a column the row has, named once in one of them and with a reason.
    pub fn engine_notes_hold(&self) -> bool {
        let refused = self.refused();
        let columns = self.body.axis().columns();
        let mut seen = Vec::new();
        self.gaps.iter().chain(self.stands).all(|&(s, why)| {
            let column = Column::Source(s);
            let fresh = !seen.contains(&column);
            seen.push(column);
            fresh
                && columns.contains(&column)
                && !refused.contains(&column)
                && !why.trim().is_empty()
        })
    }

    /// The columns of the row's axis the capability seam does not refuse and no gap leaves open.
    fn supported(&self) -> Vec<Column> {
        let refused = self.refused();
        let open = self.open_columns();
        let mut columns = self.body.axis().columns();
        columns.retain(|c| !refused.contains(c) && !open.iter().any(|(o, _)| o == c));
        columns
    }

    /// Why no test grades the row yet; none for a graded row.
    pub const fn open(&self) -> Option<&'static str> {
        match self.body {
            Body::Open(why) | Body::OpenSource(why) => Some(why),
            Body::External(_)
            | Body::LiveSource(_)
            | Body::LiveSourceFirst(_)
            | Body::LiveInto(..)
            | Body::Once(_)
            | Body::Destination(_)
            | Body::Source(_) => None,
        }
    }

    /// The row's graded cells: none for an open row, one for an external test or a row that runs once, else one per column of the axis the seam does not refuse.
    pub fn cells(&self) -> Vec<Cell> {
        match self.body {
            Body::Open(_) | Body::OpenSource(_) => Vec::new(),
            Body::External(e) => vec![Cell {
                column: None,
                test: e.test.to_string(),
                wrapped: false,
            }],
            Body::Once(_) => vec![Cell {
                column: None,
                test: self.id.to_string(),
                wrapped: true,
            }],
            Body::Destination(_) | Body::Source(_) => self
                .supported()
                .into_iter()
                .map(|c| Cell {
                    column: Some(c),
                    test: format!("{}_on_{}", self.id, c.label()),
                    wrapped: true,
                })
                .collect(),
            Body::LiveSource(live) | Body::LiveInto(live, _) => self
                .supported()
                .into_iter()
                .map(|c| Cell {
                    column: Some(c),
                    test: live.test(c),
                    wrapped: false,
                })
                .collect(),
            Body::LiveSourceFirst(live) => self
                .supported()
                .into_iter()
                .map(|c| Cell {
                    column: Some(c),
                    test: live.test_after_column(c),
                    wrapped: false,
                })
                .collect(),
        }
    }

    /// Every test the row names outside this crate, as (the file that holds it, test fn).
    pub fn externals(&self) -> Vec<(&'static str, String)> {
        match self.body {
            Body::External(e) => vec![(e.file, e.test.to_string())],
            Body::LiveSource(live) | Body::LiveInto(live, _) => self
                .supported()
                .into_iter()
                .map(|c| (live.file, live.test(c)))
                .collect(),
            Body::LiveSourceFirst(live) => self
                .supported()
                .into_iter()
                .map(|c| (live.file, live.test_after_column(c)))
                .collect(),
            Body::Once(_)
            | Body::Destination(_)
            | Body::Source(_)
            | Body::Open(_)
            | Body::OpenSource(_) => Vec::new(),
        }
    }

    /// The per-engine test names, in both name orders, the row's refused and open columns would have; a fn of such a name contradicts the refusal or the gap.
    pub fn refused_externals(&self) -> Vec<String> {
        let stem = match self.body {
            Body::LiveSource(live) | Body::LiveSourceFirst(live) | Body::LiveInto(live, _) => {
                live.stem
            }
            Body::External(_)
            | Body::Once(_)
            | Body::Destination(_)
            | Body::Source(_)
            | Body::Open(_)
            | Body::OpenSource(_) => {
                return Vec::new();
            }
        };
        self.refused()
            .into_iter()
            .chain(self.open_columns().into_iter().map(|(c, _)| c))
            .flat_map(|c| [per_column(stem, c), column_first(stem, c)])
            .collect()
    }

    /// The live body the row's generated cells call; none for a row of any other shape.
    pub const fn live(&self) -> Option<LiveBody> {
        match self.body {
            Body::LiveSource(live) | Body::LiveSourceFirst(live) | Body::LiveInto(live, _) => {
                Some(live)
            }
            Body::External(_)
            | Body::Once(_)
            | Body::Destination(_)
            | Body::Source(_)
            | Body::Open(_)
            | Body::OpenSource(_) => None,
        }
    }

    /// The warehouse the row's live body takes after the engine; none for a body that takes none.
    pub const fn warehouse(&self) -> Option<ExportTarget> {
        match self.body {
            Body::LiveInto(_, target) => Some(target),
            Body::External(_)
            | Body::LiveSource(_)
            | Body::LiveSourceFirst(_)
            | Body::Once(_)
            | Body::Destination(_)
            | Body::Source(_)
            | Body::Open(_)
            | Body::OpenSource(_) => None,
        }
    }

    /// Run one cell the way its generated wrapper does, and fail when the row has no such cell.
    pub fn run_cell(&self, column: Option<Column>) {
        assert_eq!(self.body.run(column), Ran::Ran, "{}: no such cell", self.id);
    }
}

/// The `also:` of a row, none when the row declares none.
macro_rules! also_of {
    () => {
        &[]
    };
    ($also:expr) => {
        $also
    };
}

/// The `flag:` or `oracle:` of a row, none when the row declares none.
macro_rules! flag_of {
    () => {
        None
    };
    ($flag:literal) => {
        Some($flag)
    };
}

/// The `needs:` of a row, none when the row declares none.
macro_rules! needs_of {
    () => {
        &[]
    };
    ($needs:expr) => {
        $needs
    };
}

/// The `gaps:` or `stands:` of a row, none when the row declares none.
macro_rules! engines_of {
    () => {
        &[]
    };
    ($engines:expr) => {
        $engines
    };
}

macro_rules! define_scenarios {
    ($($variant:ident => {
        matrix: $matrix:ident,
        $(also: $also:expr,)?
        id: $id:literal,
        $(flag: $flag:literal,)?
        what: $what:literal,
        codes: $codes:expr,
        $(needs: $needs:expr,)?
        $(gaps: $gaps:expr,)?
        $(stands: $stands:expr,)?
        $(oracle: $oracle:literal,)?
        body: $body:expr $(,)?
    };)+) => {
        /// One scenario row: the registry of every scenario-sourced matrix.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Scenario {
            $($variant),+
        }

        const _: () = {
            $(assert!(
                Scenario::$variant.decl().needs_have_a_source_axis(),
                concat!($id, ": `needs:` on a row with no SourceType column")
            );)+
        };

        impl Scenario {
            /// Every row of every matrix, in report order.
            pub const ALL: &'static [Scenario] = &[$(Scenario::$variant),+];

            /// What the row declares.
            pub const fn decl(self) -> Decl {
                match self {
                    $(Scenario::$variant => Decl {
                        matrix: Matrix::$matrix,
                        also: also_of!($($also)?),
                        id: $id,
                        flag: flag_of!($($flag)?),
                        what: $what,
                        codes: $codes,
                        needs: needs_of!($($needs)?),
                        gaps: engines_of!($($gaps)?),
                        stands: engines_of!($($stands)?),
                        oracle: flag_of!($($oracle)?),
                        body: $body,
                    }),+
                }
            }

            /// Run one cell of the row, as its generated wrapper does.
            pub fn run_cell(self, column: Option<Column>) {
                self.decl().run_cell(column);
            }
        }
    };
}

/// What every engine-complete CDC row needs.
const CDC: &[Capability] = &[Capability::Mode(ExportMode::Cdc)];

/// What a stream over a table that declares its columns needs: a document store has no column to cut a window on.
const CDC_COLUMNS: &[Capability] = &[
    Capability::Mode(ExportMode::Cdc),
    Capability::Mode(ExportMode::TimeWindow),
];

/// What a row needs that loads a stream of declared columns into ClickHouse.
const COLUMNS_INTO_CLICKHOUSE: &[Capability] = &[
    CDC_COLUMNS[0],
    CDC_COLUMNS[1],
    Capability::CdcLoad(rivet::config::load::LoadTargetKind::Clickhouse),
];

/// What a row needs that loads a stream of declared columns into BigQuery.
const COLUMNS_INTO_BIGQUERY: &[Capability] = &[
    CDC_COLUMNS[0],
    CDC_COLUMNS[1],
    Capability::CdcLoad(rivet::config::load::LoadTargetKind::Bigquery),
];

/// What a row needs that loads a stream of declared columns into Snowflake.
const COLUMNS_INTO_SNOWFLAKE: &[Capability] = &[
    CDC_COLUMNS[0],
    CDC_COLUMNS[1],
    Capability::CdcLoad(rivet::config::load::LoadTargetKind::Snowflake),
];

/// What a row needs that loads a stream of declared columns into an Iceberg table.
const COLUMNS_INTO_ICEBERG: &[Capability] = &[
    CDC_COLUMNS[0],
    CDC_COLUMNS[1],
    Capability::CdcLoad(rivet::config::load::LoadTargetKind::Iceberg),
];

/// What a CDC row over several tables of one export needs.
const CDC_TABLES: &[Capability] = &[Capability::Mode(ExportMode::Cdc), Capability::CdcMultiTable];

/// What a row over a cursor needs.
const INCREMENTAL: &[Capability] = &[Capability::Mode(ExportMode::Incremental)];

/// What a row over a loaded change stream needs.
const CDC_LOADED: &[Capability] = &[
    Capability::Mode(ExportMode::Cdc),
    Capability::CdcLoad(rivet::config::load::LoadTargetKind::Clickhouse),
];

/// What a row over a chunked read needs.
const CHUNKED: &[Capability] = &[Capability::Mode(ExportMode::Chunked)];

/// What a row that switches between a chunked read and a cursor needs.
const CHUNKED_AND_INCREMENTAL: &[Capability] = &[
    Capability::Mode(ExportMode::Chunked),
    Capability::Mode(ExportMode::Incremental),
];

/// What a row over a time window needs.
const TIME_WINDOW: &[Capability] = &[Capability::Mode(ExportMode::TimeWindow)];

/// What a row that switches from a time window to a cursor needs.
const TIME_WINDOW_AND_INCREMENTAL: &[Capability] = &[
    Capability::Mode(ExportMode::TimeWindow),
    Capability::Mode(ExportMode::Incremental),
];

/// What a row over the stored partitions of an export needs.
const PARTITIONS: &[Capability] = &[Capability::PartitionBy];

/// What a row over every strategy `mode: chunked` can fall to needs.
const STRATEGIES: &[Capability] = &[
    Capability::Mode(ExportMode::Incremental),
    Capability::Mode(ExportMode::Chunked),
    Capability::Mode(ExportMode::TimeWindow),
];

define_scenarios! {
    PrefixNoTrailingSlashNormalized => {
        matrix: Destination,
        id: "prefix_no_trailing_slash_normalized",
        what: "dogfood B (MEDIUM): a cloud prefix WITHOUT a trailing slash must not jam the part name onto it (`exports/mydata` + `orders.parquet` -> `exports/mydataorders.parquet`); normalize_prefix adds the slash at construction, and the three cloud backends share the one CloudDestination path, so one unit test covers all. Live-verified on real GCS.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/destination/cloud.rs",
            test: "normalize_prefix_appends_a_trailing_slash_only_when_needed",
        }),
    };
    RowCountParityAcrossBackends => {
        matrix: Destination,
        id: "row_count_parity_across_backends",
        what: "the SAME export to local vs S3 vs GCS yields IDENTICAL row counts: one body compares the backends against each other, an independent cross-backend oracle (the fake-gcs count == real-GCS count == source via a DuckDB re-read).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_destination_parity.rs",
            test: "destination_parity_row_counts_match_across_local_s3_gcs",
        }),
    };
    ValidateVerdictIsAdvisoryNotARunGate => {
        matrix: Destination,
        id: "validate_verdict_is_advisory_not_a_run_gate",
        what: "dogfood A (design, ADR-0001 I7 MFN): `run --validate` populates the report/metrics verdict but is NON-fatal; the HARD gate is the standalone `rivet validate` command (exit 3) and `--reconcile`. Destination-agnostic: the verdict path is the same for every backend, so the body runs once.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/roast_metric_validated_ordering.rs",
            test: "roast_metric_validated_matches_final_summary_verdict",
        }),
    };
    ModeRefusedByItsCode => {
        matrix: FailLoud,
        id: "a_mode_the_engine_does_not_carry_is_refused_by_its_code",
        what: "an export mode an engine does not carry (a capability the seam refuses for it) is refused when its config loads, by the seam's code and before any connect; a mode it carries loads. One body, one cell per `SourceType`: no per-engine match.",
        codes: &[codes::CONFIG_SOURCE_MODE_UNSUPPORTED],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/tests/validation.rs",
            test: "the_config_check_reads_the_capability_answer_on_every_engine",
        }),
    };
    CdcVanishedAnchorLoud => {
        matrix: FailLoud,
        id: "cdc_vanished_anchor_loud",
        what: "CDC resume anchor gone (slot dropped / binlog purged / LSN past retention) → loud error naming the re-baseline, never a silent re-anchor that skips changes",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "pg_cdc_vanished_slot_with_checkpoint_fails_loudly_not_recreates",
        }),
    };
    CdcVanishedAnchorLoudMssqlCdcResumePastRetentionErrorsNotASilentGap => {
        matrix: FailLoud,
        id: "cdc_vanished_anchor_loud__mssql_cdc_resume_past_retention_errors_not_a_silent_gap",
        what: "the condition of row `cdc_vanished_anchor_loud`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_cdc_resume_past_retention_errors_not_a_silent_gap",
        }),
    };
    CdcUnroutableConfiguredTableLoud => {
        matrix: FailLoud,
        id: "cdc_unroutable_configured_table_loud",
        what: "a configured `table:` that NO change event can ever name (a PostgreSQL partitioned parent / view / matview; a MySQL VIEW, whose binlog Table_map names the BASE table; a SQL Server capture instance whose catalog identity differs) → loud AT OPEN, before any ack, never a 0-row `status: success` past an advanced cursor. Which LOUD is owed follows the error's permanence, and the split is load-bearing rather than a softening: a relation that EXISTS and can never emit under the configured name is a permanent error → BAIL (the three SQL engines; downgrading one to a warning is this shape's mutant). A name that is merely ABSENT and would become valid at the first write is pending, not wrong → loud WARNING naming what the catalog does hold (Mongo, where a collection is born on its first write; on the SQL engines the absent name is already loud through the schema probe, so no engine trades a bail for a warning)",
        codes: &[codes::SOURCE_CDC_TABLE_UNRESOLVED],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_pg_cdc_refuses_a_partitioned_parent_before_acking_the_slot",
        }),
    };
    CdcUnroutableConfiguredTableLoudRoastMysqlCdcRefusesAViewWhoseBinlogIdentityIsTheBaseTable => {
        matrix: FailLoud,
        id: "cdc_unroutable_configured_table_loud__roast_mysql_cdc_refuses_a_view_whose_binlog_identity_is_the_base_table",
        what: "the condition of row `cdc_unroutable_configured_table_loud`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_mysql_cdc_refuses_a_view_whose_binlog_identity_is_the_base_table",
        }),
    };
    CdcUnroutableConfiguredTableLoudMssqlCdcCaptureInstanceNameMustNotDecideTheTable => {
        matrix: FailLoud,
        id: "cdc_unroutable_configured_table_loud__mssql_cdc_capture_instance_name_must_not_decide_the_table",
        what: "the condition of row `cdc_unroutable_configured_table_loud`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_cdc_capture_instance_name_must_not_decide_the_table",
        }),
    };
    CdcUnroutableConfiguredTableLoudMongoCdcRefusesAConfiguredCollectionThatDoesNotExist => {
        matrix: FailLoud,
        id: "cdc_unroutable_configured_table_loud__mongo_cdc_refuses_a_configured_collection_that_does_not_exist",
        what: "the condition of row `cdc_unroutable_configured_table_loud`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mongo.rs",
            test: "mongo_cdc_refuses_a_configured_collection_that_does_not_exist",
        }),
    };
    CdcUnroutableConfiguredTableLoudOracleCdcRefusesAViewBeforeTheFirstAck => {
        matrix: FailLoud,
        id: "cdc_unroutable_configured_table_loud__oracle_cdc_refuses_a_view_before_the_first_ack",
        what: "the condition of row `cdc_unroutable_configured_table_loud`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_refuses_a_view_before_the_first_ack",
        }),
    };
    CdcTruncateLoudNotASilentDivergence => {
        matrix: FailLoud,
        id: "cdc_truncate_loud_not_a_silent_divergence",
        what: "a TRUNCATE on a captured table → loud bail naming the re-baseline, never a silent drop that leaves the destination holding rows the source no longer has (no row-removal events carry them, so no later capture can reconcile it)",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_mysql_cdc_refuses_a_truncate_instead_of_silently_diverging",
        }),
    };
    CdcTruncateLoudNotASilentDivergenceOracleCdcRefusesATruncateOfACapturedTableOnEveryRerun => {
        matrix: FailLoud,
        id: "cdc_truncate_loud_not_a_silent_divergence__oracle_cdc_refuses_a_truncate_of_a_captured_table_on_every_rerun",
        what: "the condition of row `cdc_truncate_loud_not_a_silent_divergence`, graded by this body.",
        codes: &[codes::SOURCE_CDC_TRUNCATED],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_refuses_a_truncate_of_a_captured_table_on_every_rerun",
        }),
    };
    CdcTruncateLoudNotASilentDivergenceOracleCdcRefusesADdlThatMovesRowsWithoutRowChanges => {
        matrix: FailLoud,
        id: "cdc_truncate_loud_not_a_silent_divergence__oracle_cdc_refuses_a_ddl_that_moves_rows_without_row_changes",
        what: "a partition dropped or exchanged, a table dropped and created again, moved INCLUDING ROWS or emptied through its parent, on Oracle: the condition of row `cdc_truncate_loud_not_a_silent_divergence`.",
        codes: &[codes::SOURCE_CDC_TRUNCATED],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_refuses_a_ddl_that_moves_rows_without_row_changes",
        }),
    };
    CdcTruncateLoudNotASilentDivergenceMssqlCdcRefusesASwitchThatMovesRowsWithoutChangeRows => {
        matrix: FailLoud,
        id: "cdc_truncate_loud_not_a_silent_divergence__mssql_cdc_refuses_a_switch_that_moves_rows_without_change_rows",
        what: "rows moved out of or into a captured table by ALTER TABLE ... SWITCH, with and without a partition number, on SQL Server: the condition of row `cdc_truncate_loud_not_a_silent_divergence`.",
        codes: &[codes::SOURCE_CDC_TRUNCATED],
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_cdc_refuses_a_switch_that_moves_rows_without_change_rows",
        }),
    };
    HostileNumericValueLoud => {
        matrix: FailLoud,
        id: "hostile_numeric_value_loud",
        what: "a non-finite value (NaN/Inf) in a lossy fixed-point numeric → loud error, never a silent NULL / truncate-to-zero",
        codes: &[codes::SOURCE_CDC_CELL_UNSUPPORTED],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "pg_cdc_hostile_floats_match_batch_and_nan_numeric_fails_loudly",
        }),
    };
    OverrideUnreadValueNeverNulled => {
        matrix: FailLoud,
        id: "override_unread_value_never_nulled",
        what: "a `columns:` override whose declared type cannot read a source value (an integer under float8, a double under int8) → the value delivered exactly, or a coded refusal naming the column and the remedy, never a NULL column with exit 0",
        codes: &[codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_int_to_float_override.rs",
            test: "a_declared_override_delivers_the_source_or_refuses_by_code_postgres",
        }),
    };
    OverrideUnreadValueNeverNulledAValueTheDeclaredTypeDoesNotReadIsRefusedNeverNulledMysql => {
        matrix: FailLoud,
        id: "override_unread_value_never_nulled__a_value_the_declared_type_does_not_read_is_refused_never_nulled_mysql",
        what: "the condition of row `override_unread_value_never_nulled`, graded by this body.",
        codes: &[codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_int_to_float_override.rs",
            test: "a_value_the_declared_type_does_not_read_is_refused_never_nulled_mysql",
        }),
    };
    OverrideUnreadValueNeverNulledADeclaredOverrideDeliversTheSourceOrRefusesByCodeMssql => {
        matrix: FailLoud,
        id: "override_unread_value_never_nulled__a_declared_override_delivers_the_source_or_refuses_by_code_mssql",
        what: "the condition of row `override_unread_value_never_nulled`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_int_to_float_override.rs",
            test: "a_declared_override_delivers_the_source_or_refuses_by_code_mssql",
        }),
    };
    OverrideUnreadValueNeverNulledAColumnsOverrideOnANumericFieldNeverNullsItMongo => {
        matrix: FailLoud,
        id: "override_unread_value_never_nulled__a_columns_override_on_a_numeric_field_never_nulls_it_mongo",
        what: "the condition of row `override_unread_value_never_nulled`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_int_to_float_override.rs",
            test: "a_columns_override_on_a_numeric_field_never_nulls_it_mongo",
        }),
    };
    OverrideUnreadValueNeverNulledADeclaredOverrideDeliversTheSourceOrRefusesByCodeOracle => {
        matrix: FailLoud,
        id: "override_unread_value_never_nulled__a_declared_override_delivers_the_source_or_refuses_by_code_oracle",
        what: "the condition of row `override_unread_value_never_nulled`, graded by this body.",
        codes: &[codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_int_to_float_override.rs",
            test: "a_declared_override_delivers_the_source_or_refuses_by_code_oracle",
        }),
    };
    JsonOverrideOverTextThatIsNotJsonIsRefused => {
        matrix: FailLoud,
        id: "json_override_over_text_that_is_not_json_is_refused",
        what: "a `columns: {c: json}` override over a text or character value that is not one JSON document → RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) naming the column, never the value, with the `c: text` remedy that delivers the server's text; a full or incremental run stops before any write, a chunked run keeps the earlier chunks of that run without _SUCCESS; after the remedy an incremental run continues from the same state and a chunked --resume gives RIVET_STATE_RUN_SHAPE_CHANGED (exit 5); a MySQL blob or geometry is refused by type with RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1); JSON of any depth and number range delivers as before, and a native json column without an override is not re-read; a declared native PostgreSQL json holding a lone high surrogate escape (u+d800) is refused with exit 5, undeclared it is delivered (batch converter and CDC flush share one check)",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External {
            file: "tests/live/live_json_override_text.rs",
            test: "a_json_override_delivers_json_text_or_refuses_by_code_postgres",
        }),
    };
    JsonOverrideOverTextThatIsNotJsonIsRefusedAJsonOverrideDeliversJsonTextOrRefusesByCodeMysql => {
        matrix: FailLoud,
        id: "json_override_over_text_that_is_not_json_is_refused__a_json_override_delivers_json_text_or_refuses_by_code_mysql",
        what: "the condition of row `json_override_over_text_that_is_not_json_is_refused`, graded by this body.",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE, codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_json_override_text.rs",
            test: "a_json_override_delivers_json_text_or_refuses_by_code_mysql",
        }),
    };
    JsonOverrideOverTextThatIsNotJsonIsRefusedAJsonOverrideDeliversJsonTextOrRefusesByCodeMssql => {
        matrix: FailLoud,
        id: "json_override_over_text_that_is_not_json_is_refused__a_json_override_delivers_json_text_or_refuses_by_code_mssql",
        what: "the condition of row `json_override_over_text_that_is_not_json_is_refused`, graded by this body.",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External {
            file: "tests/live/live_json_override_text.rs",
            test: "a_json_override_delivers_json_text_or_refuses_by_code_mssql",
        }),
    };
    JsonOverrideOverTextThatIsNotJsonIsRefusedAJsonOverrideOnAMongoExportRefusesAPairItDoesNotReadAndDeliversJsonMongo => {
        matrix: FailLoud,
        id: "json_override_over_text_that_is_not_json_is_refused__a_json_override_on_a_mongo_export_refuses_a_pair_it_does_not_read_and_delivers_json_mongo",
        what: "the condition of row `json_override_over_text_that_is_not_json_is_refused`, graded by this body.",
        codes: &[codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_json_override_text.rs",
            test: "a_json_override_on_a_mongo_export_refuses_a_pair_it_does_not_read_and_delivers_json_mongo",
        }),
    };
    JsonOverrideOverTextThatIsNotJsonIsRefusedAJsonOverrideDeliversJsonTextOrRefusesByCodeOracle => {
        matrix: FailLoud,
        id: "json_override_over_text_that_is_not_json_is_refused__a_json_override_delivers_json_text_or_refuses_by_code_oracle",
        what: "the condition of row `json_override_over_text_that_is_not_json_is_refused`, graded by this body.",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External {
            file: "tests/live/live_json_override_text.rs",
            test: "a_json_override_delivers_json_text_or_refuses_by_code_oracle",
        }),
    };
    JsonOverrideOverNeverJsonTextRefused => {
        matrix: FailLoud,
        id: "json_override_over_never_json_text_refused",
        what: "a `columns: {c: json}` override over a column whose text is never JSON (a date, time, timestamp, uuid or interval; a PostgreSQL xml document; a PostgreSQL bytea; a PostgreSQL array; every PostgreSQL type with no Arrow mapping, composites, ranges and bit strings included, except the ones whose text is the value's own JSON (numeric, xid, xid8, cid, char, citext, refcursor, unknown, pg_ndistinct, pg_dependencies, pgvector vector and halfvec); on SQL Server also xml, a CLR UDT, a sql_variant and binary or varbinary; MySQL bit, binary, varbinary and the blob family; Oracle RAW, LONG RAW and BLOB) → RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1) at check and at run, on batch and on the CDC baseline and stream legs (a_json_override_over_a_type_that_is_never_json_is_refused_by_the_stream_{postgres,mysql}, a_json_override_over_json_text_is_delivered_on_the_stream_{postgres,mssql,oracle}, a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_{postgres,mysql,mssql,oracle}, whose SQL Server rows include binary and varbinary); an Oracle XMLTYPE under json is refused on batch only (a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_oracle, whose remedy delivers the document), and an Oracle LONG RAW and BLOB likewise (batch only), because every CDC run of a table holding one stops RIVET_SOURCE_CDC_TABLE_UNSUPPORTED before any override is read (a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_oracle); the message names the `text` remedy only where both CDC legs deliver `text` alike, and every printed remedy is run over the leftover state by those cells; a type that can hold JSON is delivered as before, and a json override over an integer, boolean, float or numeric column is delivered on the CDC stream as before and is not routed to the batch table, a PostgreSQL array is refused at check and at run on the stream too (an_array_under_a_json_override_is_refused_at_run_on_the_stream_postgres); a type that can hold JSON is read value by value by json_override_over_text_that_is_not_json_is_refused",
        codes: &[codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_json_override_never_json.rs",
            test: "a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_postgres",
        }),
    };
    JsonOverrideOverNeverJsonTextRefusedAJsonOverrideOverATypeThatIsNeverJsonIsRefusedAndTheRestIsDeliveredMysql => {
        matrix: FailLoud,
        id: "json_override_over_never_json_text_refused__a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_mysql",
        what: "the condition of row `json_override_over_never_json_text_refused`, graded by this body.",
        codes: &[codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_json_override_never_json.rs",
            test: "a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_mysql",
        }),
    };
    JsonOverrideOverNeverJsonTextRefusedAJsonOverrideOverATypeThatIsNeverJsonIsRefusedAndTheRestIsDeliveredMssql => {
        matrix: FailLoud,
        id: "json_override_over_never_json_text_refused__a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_mssql",
        what: "the condition of row `json_override_over_never_json_text_refused`, graded by this body.",
        codes: &[codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_json_override_never_json.rs",
            test: "a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_mssql",
        }),
    };
    JsonOverrideOverNeverJsonTextRefusedAJsonOverrideOverATypeThatIsNeverJsonIsRefusedAndTheRestIsDeliveredOracle => {
        matrix: FailLoud,
        id: "json_override_over_never_json_text_refused__a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_oracle",
        what: "the condition of row `json_override_over_never_json_text_refused`, graded by this body.",
        codes: &[codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_json_override_never_json.rs",
            test: "a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_oracle",
        }),
    };
    OverrideValueRefusalOneCodeOnEveryLeg => {
        matrix: FailLoud,
        id: "override_value_refusal_one_code_on_every_leg",
        what: "a value a `columns:` override cannot hold → RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) on the batch converter, the CDC snapshot leg and the CDC stream leg alike; RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1) only for a wire type the declared type cannot read; a decimal with more fraction digits than the declared scale is a value refusal on the stream as on batch",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE, codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "crates/rivet-source/src/source/cdc/value.rs",
            test: "an_override_refusal_by_value_carries_the_value_code_as_batch_does",
        }),
    };
    OverrideValueRefusalOneCodeOnEveryLegOracleCdcADateOverrideRefusesATimeOfDayNotDropsIt => {
        matrix: FailLoud,
        id: "override_value_refusal_one_code_on_every_leg__oracle_cdc_a_date_override_refuses_a_time_of_day_not_drops_it",
        what: "the condition of row `override_value_refusal_one_code_on_every_leg`, graded by this body.",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_a_date_override_refuses_a_time_of_day_not_drops_it",
        }),
    };
    AStreamValueIsTheBatchValue => {
        matrix: Cdc,
        also: &[Matrix::FailLoud],
        id: "a_stream_value_is_the_batch_value",
        what: "a value under a declared type is one value on the change stream and on the batch export of the same table, for each type whose stream and batch readers differ, under `text` and under no override (MongoDB: the document); an integer a `float8` override cannot hold exactly (9007199254740993) is refused RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) by the stream and never rounded by the batch export; a `columns:` key that names a column in another case is refused RIVET_CONFIG_COLUMN_OVERRIDE_CASE (exit 1) by both. MongoDB takes no override of a field, so only the documents are compared there",
        codes: &[
            codes::SOURCE_VALUE_UNREPRESENTABLE,
            codes::CONFIG_COLUMN_OVERRIDE_CASE,
        ],
        needs: &[Capability::Mode(ExportMode::Cdc)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cdc_batch_values.rs",
            body: "a_stream_value_is_the_batch_value",
            stem: "a_stream_value_is_the_batch_value",
        }),
    };
    OverrideTextOverATypedColumnIsAdmittedWhereOneSpellingIsProven => {
        matrix: FailLoud,
        also: &[Matrix::CdcTypeFidelity],
        id: "override_text_over_a_typed_column_is_admitted_where_one_spelling_is_proven",
        what: "a PostgreSQL boolean, smallint, integer, bigint, oid or integer domain, or a SQL Server bigint, int, smallint, tinyint, decimal, numeric, money or smallmoney column declared `text` under `columns:` is delivered as the server's own text by a batch export, the CDC baseline leg and the change stream alike (one spelling per value in one `__changes` log), where a batch export and a CDC baseline leg refused it RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1) before 2026-11-30; a PostgreSQL timestamp column declared `text` on a stream-only export is the server's own text too",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_value_refusal_text_remedy_cdc.rs",
            test: "a_declared_text_over_a_column_the_stream_spells_alike_is_delivered_in_one_spelling_on_every_leg_postgres",
        }),
    };
    OverrideTextOverATypedColumnTheStreamSpellsOtherwiseIsRefusedOnTheBaseline => {
        matrix: FailLoud,
        id: "override_text_over_a_typed_column_the_stream_spells_otherwise_is_refused_on_the_baseline",
        what: "a PostgreSQL bytea, real or double precision column, or a SQL Server bit, float, real, time, binary, varbinary or image column, declared `text` under `columns:` on a batch export or a CDC export with a pending baseline is refused RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1) naming the column, the wire type and the remedy, because the change stream renders these cells in its own form (bytes as UTF-8 or `\\x` hex, a float through Rust's shortest decimal, a bit as true/false, a time with nine fraction digits) while the server's text is another; a stream-only export is admitted as before and keeps the stream's own form",
        codes: &[codes::SOURCE_OVERRIDE_WIRE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_mssql_ns_override.rs",
            test: "a_declared_text_over_a_typed_column_the_stream_spells_otherwise_is_refused_on_the_baseline",
        }),
    };
    OverrideIntegerTextWholeCellOnly => {
        matrix: FailLoud,
        id: "override_integer_text_whole_cell_only",
        what: "a text cell under an integer override is an integer only when the whole cell is one: `1.5`, `1.0`, `1e3`, `12abc`, a cell with a space, empty and `-` are refused RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) on the batch converter, the CDC snapshot and the CDC stream through one reading (`whole_int_text`), never cut to a leading prefix or truncated to its integer part",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/decimal.rs",
            test: "whole_int_text_accepts_only_a_whole_cell_integer",
        }),
    };
    CheckRefusesAnOverrideItCouldNotAdmit => {
        matrix: FailLoud,
        id: "check_refuses_an_override_it_could_not_admit",
        what: "a `columns:` override that `check`, `doctor` or `plan` could not check against the catalog because the source connection failed → RIVET_SOURCE_CONNECT_FAILED (exit 2) naming the export, never a pass that leaves run to refuse RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH; an export with no override plans as before",
        codes: const { &[rivet::error::ConnectFailed::source_code()] },
        body: Body::External(External {
            file: "src/pipeline_tests/planning.rs",
            test: "an_unreachable_source_refuses_an_unadmitted_override_and_not_a_plain_plan",
        }),
    };
    StrictModeUnsafeTypeGates => {
        matrix: FailLoud,
        id: "strict_mode_unsafe_type_gates",
        what: "--strict + an unsafe/unsupported source type (or a target-Fail type) → non-zero exit naming the column; without --strict, a printed un-gated note",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cli_flags.rs",
            test: "check_strict_exits_nonzero_for_unsafe_type",
        }),
    };
    CrossShapeManifestClobberRefused => {
        matrix: FailLoud,
        id: "cross_shape_manifest_clobber_refused",
        what: "a batch export and a CDC export sharing one destination prefix → refused (their manifests would clobber), never a silent overwrite",
        codes: &[codes::DEST_PREFIX_MODE_MISMATCH],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/manifest.rs",
            test: "cross_shape_overwrite_is_refused_same_shape_allowed",
        }),
    };
    CrossShapeManifestClobberRefusedCdcScaffoldGetsItsOwnPrefixAndCrossShapeOverwriteIsRefused => {
        matrix: FailLoud,
        id: "cross_shape_manifest_clobber_refused__cdc_scaffold_gets_its_own_prefix_and_cross_shape_overwrite_is_refused",
        what: "the condition of row `cross_shape_manifest_clobber_refused`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mbt.rs",
            test: "cdc_scaffold_gets_its_own_prefix_and_cross_shape_overwrite_is_refused",
        }),
    };
    CrossShapeManifestClobberRefusedABatchExportOverACdcPrefixIsRefusedBeforeAPlanAnchorOrCursorIsStoredMssql => {
        matrix: FailLoud,
        id: "cross_shape_manifest_clobber_refused__a_batch_export_over_a_cdc_prefix_is_refused_before_a_plan_anchor_or_cursor_is_stored_mssql",
        what: "the condition of row `cross_shape_manifest_clobber_refused`, graded by this body.",
        codes: &[codes::DEST_PREFIX_MODE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_chunked_recovery.rs",
            test: "a_batch_export_over_a_cdc_prefix_is_refused_before_a_plan_anchor_or_cursor_is_stored_mssql",
        }),
    };
    CrossShapeManifestClobberRefusedAMongoBatchExportOverACdcPrefixIsRefusedBeforeAPlanAnchorOrCursorIsStored => {
        matrix: FailLoud,
        id: "cross_shape_manifest_clobber_refused__a_mongo_batch_export_over_a_cdc_prefix_is_refused_before_a_plan_anchor_or_cursor_is_stored",
        what: "the condition of row `cross_shape_manifest_clobber_refused`, graded by this body.",
        codes: &[codes::DEST_PREFIX_MODE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_mongo.rs",
            test: "a_mongo_batch_export_over_a_cdc_prefix_is_refused_before_a_plan_anchor_or_cursor_is_stored",
        }),
    };
    CrossShapeManifestClobberRefusedABatchExportOverACdcPrefixIsRefusedBeforeAPlanAnchorOrCursorIsStoredOracle => {
        matrix: FailLoud,
        id: "cross_shape_manifest_clobber_refused__a_batch_export_over_a_cdc_prefix_is_refused_before_a_plan_anchor_or_cursor_is_stored_oracle",
        what: "the condition of row `cross_shape_manifest_clobber_refused`, graded by this body.",
        codes: &[codes::DEST_PREFIX_MODE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/live_chunked_recovery.rs",
            test: "a_batch_export_over_a_cdc_prefix_is_refused_before_a_plan_anchor_or_cursor_is_stored_oracle",
        }),
    };
    RemotePlaintextTlsRefused => {
        matrix: FailLoud,
        id: "remote_plaintext_tls_refused",
        what: "a remote (non-loopback) plaintext connection with no tls: block → refused on policy (CWE-319), not attempted; loopback plaintext stays allowed",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/sec_tls_defaults.rs",
            test: "sec_remote_plaintext_pg_is_loud",
        }),
    };
    RemotePlaintextSinkRefused => {
        matrix: FailLoud,
        id: "remote_plaintext_sink_refused",
        what: "a remote (non-loopback) plaintext an http-scheme  ClickHouse load.url or Slack webhook_url → refused at config load with RIVET_CONFIG_REMOTE_PLAINTEXT (exit 1); a remote an http-scheme  RIVET_BQ_API_ENDPOINT stops the BigQuery load with the same code, and a Google key whose `token_uri`, `token_url` or `service_account_impersonation_url` is one is refused before it is used; https and loopback stay allowed",
        codes: &[codes::CONFIG_REMOTE_PLAINTEXT],
        body: Body::External(External {
            file: "tests/offline/property_refusal_names_true_cause.rs",
            test: "every_refusal_is_coded_and_names_the_true_cause",
        }),
    };
    RemotePlaintextSpellingCannotHideTheHost => {
        matrix: FailLoud,
        id: "remote_plaintext_spelling_cannot_hide_the_host",
        what: "the remote-plaintext and cloud-endpoint loopback gates read a URL with the parser the HTTP client uses, so `http:/host`, `http:host`, `ht<TAB>tp://host` and `an http-scheme host\\@127.0.0.1` are refused with RIVET_CONFIG_REMOTE_PLAINTEXT (ClickHouse `load.url`, Slack `webhook_url`) or RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE (S3/GCS/Azure `endpoint`), and a URL that does not parse is refused with the same plaintext code; the host the client dials is the host named",
        codes: &[codes::CONFIG_REMOTE_PLAINTEXT],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/tests/validation.rs",
            test: "a_remote_plaintext_url_in_a_spelling_the_client_normalises_is_refused",
        }),
    };
    CaFileOtherCaIsRefused => {
        matrix: FailLoud,
        id: "ca_file_other_ca_is_refused",
        what: "`tls.ca_file` names one CA and the server certificate was signed by another: refused under `verify-ca` and `verify-full`, and a certificate signed by the ca_file CA is accepted",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/tls_ca_file_sole_anchor.rs",
            test: "postgres_wrong_ca_is_refused",
        }),
    };
    CaFileOtherCaIsRefusedMysqlWrongCaIsRefused => {
        matrix: FailLoud,
        id: "ca_file_other_ca_is_refused__mysql_wrong_ca_is_refused",
        what: "the condition of row `ca_file_other_ca_is_refused`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/tls_ca_file_sole_anchor.rs",
            test: "mysql_wrong_ca_is_refused",
        }),
    };
    CaFileOtherCaIsRefusedMssqlWrongCaIsRefused => {
        matrix: FailLoud,
        id: "ca_file_other_ca_is_refused__mssql_wrong_ca_is_refused",
        what: "the condition of row `ca_file_other_ca_is_refused`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/tls_ca_file_sole_anchor.rs",
            test: "mssql_wrong_ca_is_refused",
        }),
    };
    CaFileOtherCaIsRefusedMongoWrongCaIsRefused => {
        matrix: FailLoud,
        id: "ca_file_other_ca_is_refused__mongo_wrong_ca_is_refused",
        what: "the condition of row `ca_file_other_ca_is_refused`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/tls_ca_file_sole_anchor.rs",
            test: "mongo_wrong_ca_is_refused",
        }),
    };
    CaFileIsTheOnlyTrustAnchor => {
        matrix: FailLoud,
        id: "ca_file_is_the_only_trust_anchor",
        what: "`tls.ca_file` is the only trust anchor: a server certificate a system-trusted CA signed is refused when ca_file names another CA (libpq sslrootcert semantics); without ca_file the system store decides",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/tls_ca_file_sole_anchor.rs",
            test: "postgres_system_store_is_not_a_second_anchor",
        }),
    };
    CaFileIsTheOnlyTrustAnchorMysqlSystemStoreIsNotASecondAnchor => {
        matrix: FailLoud,
        id: "ca_file_is_the_only_trust_anchor__mysql_system_store_is_not_a_second_anchor",
        what: "the condition of row `ca_file_is_the_only_trust_anchor`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/tls_ca_file_sole_anchor.rs",
            test: "mysql_system_store_is_not_a_second_anchor",
        }),
    };
    CaFileIsTheOnlyTrustAnchorMssqlSystemStoreIsNotASecondAnchor => {
        matrix: FailLoud,
        id: "ca_file_is_the_only_trust_anchor__mssql_system_store_is_not_a_second_anchor",
        what: "the condition of row `ca_file_is_the_only_trust_anchor`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/tls_ca_file_sole_anchor.rs",
            test: "mssql_system_store_is_not_a_second_anchor",
        }),
    };
    CaFileIsTheOnlyTrustAnchorMongoSystemStoreIsNotASecondAnchor => {
        matrix: FailLoud,
        id: "ca_file_is_the_only_trust_anchor__mongo_system_store_is_not_a_second_anchor",
        what: "the condition of row `ca_file_is_the_only_trust_anchor`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/tls_ca_file_sole_anchor.rs",
            test: "mongo_system_store_is_not_a_second_anchor",
        }),
    };
    CliUnknownExportLoud => {
        matrix: FailLoud,
        id: "cli_unknown_export_loud",
        what: "a typo'd -e/--export on ANY inspect command (state files/chunks/progression, metrics, journal, reset) → loud error naming the known exports, never a silent empty-state exit 0 (dogfood MED: files/chunks/progression accepted an unknown name silently while metrics/journal/reset rejected it — the wired-into-only-some class)",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/cli.rs",
            test: "inspect_handlers_reject_an_unknown_export",
        }),
    };
    CliUnresolvedPlaceholderLoud => {
        matrix: FailLoud,
        id: "cli_unresolved_placeholder_loud",
        what: "an unresolved ${var} in the config (run / plan / check) → loud error that names --param AND the env var, never a silent empty-string substitution (dogfood MED: the message used to blame only the environment variable)",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/tests/mod.rs",
            test: "env_var_substitution_missing_var_is_hard_error",
        }),
    };
    CliMalformedParamLoud => {
        matrix: FailLoud,
        id: "cli_malformed_param_loud",
        what: "a malformed --param foo (no '=') → loud error, never silently dropped and then surfaced downstream as a misleading 'environment variable foo is not set' (dogfood LOW)",
        codes: &[codes::CLI_VALUE_INVALID],
        body: Body::External(External {
            file: "src/cli/params.rs",
            test: "parse_params_no_equals_is_a_loud_error",
        }),
    };
    CdcNdjsonBinaryLossless => {
        matrix: FailLoud,
        id: "cdc_ndjson_binary_lossless",
        what: "a genuinely-binary column (bytea / uuid / GUID bytes) in CDC NDJSON stdout → lossless PG-style hex (\\x…), never a silent from_utf8_lossy U+FFFD replacement that destroys the bytes (dogfood MED)",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source/src/source/cdc/value.rs",
            test: "to_json_bytes_are_lossless_utf8_verbatim_binary_hex",
        }),
    };
    LoadLeaseKeeperUnavailableLoud => {
        matrix: FailLoud,
        id: "load_lease_keeper_unavailable_loud",
        what: "a PostgreSQL-state `rivet load` whose lease keeper cannot connect (the state role's connection limit is spent) → RIVET_STATE_LEASE_KEEPER_UNAVAILABLE on every cycle, no warehouse table, no lease row and no ledger row; never LOAD OK under a lease nothing renews",
        codes: &[codes::STATE_LEASE_KEEPER_UNAVAILABLE],
        body: Body::External(External {
            file: "tests/live/live_load_lease_keeper.rs",
            test: "a_load_that_cannot_open_its_lease_keeper_refuses_twice_then_loads",
        }),
    };
    LoadLeaseLostMidLoadLoud => {
        matrix: FailLoud,
        id: "load_lease_lost_mid_load_loud",
        what: "a PostgreSQL-state `rivet load` stalled past its lease TTL while another holder takes the lease → RIVET_STATE_LEASE_LOST before the warehouse write, the ledger row `refused`, the other holder's row untouched; the next load loads the table",
        codes: &[codes::STATE_LEASE_LOST],
        body: Body::External(External {
            file: "tests/live/live_load_lease_keeper.rs",
            test: "a_load_whose_lease_is_taken_mid_load_writes_nothing_and_is_recorded_refused",
        }),
    };
    LoadLeaseLostDuringTheWriteLoud => {
        matrix: FailLoud,
        id: "load_lease_lost_during_the_write_loud",
        what: "a PostgreSQL-state `rivet load` stalled while it writes the warehouse, its lease taken by another holder → RIVET_LOAD_LEASE_LOST_DURING_WRITE (exit 3) after the write, the ledger row `failed` (the table stays rivet's own), never a `success`; the next load loads the table",
        codes: &[codes::LOAD_LEASE_LOST_DURING_WRITE],
        body: Body::External(External {
            file: "tests/live/live_load_lease_keeper.rs",
            test: "a_load_whose_lease_is_taken_during_the_write_fails_and_is_recorded_failed",
        }),
    };
    PooledLoadShortOfFileDescriptorsKeepsItsLeases => {
        matrix: FailLoud,
        id: "pooled_load_short_of_file_descriptors_keeps_its_leases",
        what: "a PostgreSQL-state `rivet load --pool 16` capped at 150 open files → no `state_lease` row is ever past its expiry while the load runs (the state server's own clock), the tables that cannot be loaded fail loudly, and the next uncapped load loads every table",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_lease_keeper.rs",
            test: "a_pooled_load_short_of_file_descriptors_never_runs_under_a_lapsed_lease",
        }),
    };
    RefusalLoadValueOutOfTargetRange => {
        matrix: FailLoud,
        id: "refusal_load_value_out_of_target_range",
        what: "RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE: a value the warehouse type cannot hold",
        codes: &[codes::LOAD_VALUE_OUT_OF_TARGET_RANGE],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_null_array_is_refused_not_loaded_as_an_empty_array",
        }),
    };
    RefusalLoadValueOutOfTargetRangeTheRemediesTheNullArrayRefusalNamesLoad => {
        matrix: FailLoud,
        id: "refusal_load_value_out_of_target_range__the_remedies_the_null_array_refusal_names_load",
        what: "the condition of row `refusal_load_value_out_of_target_range`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "the_remedies_the_null_array_refusal_names_load",
        }),
    };
    RefusalLoadBufferNotCompacted => {
        matrix: FailLoud,
        id: "refusal_load_buffer_not_compacted",
        what: "RIVET_LOAD_BUFFER_NOT_COMPACTED: a whole-table pass over a base whose buffer still holds older changes",
        codes: &[codes::LOAD_BUFFER_NOT_COMPACTED, codes::LOAD_TARGET_NOT_RIVETS],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "the_pre_write_ownership_and_buffer_checks_carry_their_codes",
        }),
    };
    RefusalLoadChangelogPartitionChanged => {
        matrix: FailLoud,
        id: "refusal_load_changelog_partition_changed",
        what: "RIVET_LOAD_CHANGELOG_PARTITION_CHANGED: a change log partitioned otherwise than the load declares",
        codes: &[codes::LOAD_CHANGELOG_PARTITION_CHANGED],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "each_append_stop_carries_its_code",
        }),
    };
    RefusalLoadColumnRespelled => {
        matrix: FailLoud,
        id: "refusal_load_column_respelled",
        what: "RIVET_LOAD_COLUMN_RESPELLED: a source column renamed between runs that are still unloaded",
        codes: &[codes::LOAD_COLUMN_RESPELLED],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "each_load_glue_stop_carries_its_code",
        }),
    };
    RefusalLoadRebaselineOverChanges => {
        matrix: FailLoud,
        id: "refusal_load_rebaseline_over_changes",
        what: "RIVET_LOAD_REBASELINE_OVER_CHANGES: a re-snapshot loaded over a change log that still holds the stream is refused with the log untouched, until the printed TRUNCATE",
        codes: &[codes::LOAD_REBASELINE_OVER_CHANGES],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_mongo_re_snapshot_over_a_log_holding_the_stream_is_refused_until_truncated",
        }),
    };
    RefusalLoadCompactBaseMissing => {
        matrix: FailLoud,
        id: "refusal_load_compact_base_missing",
        what: "RIVET_LOAD_COMPACT_BASE_MISSING: `rivet compact` over a buffer whose base table does not exist",
        codes: &[codes::LOAD_COMPACT_BASE_MISSING],
        body: Body::External(External {
            file: "src/load_tests/compact.rs",
            test: "each_compact_refusal_carries_its_code",
        }),
    };
    RefusalLoadEmptyRunUnsupported => {
        matrix: FailLoud,
        id: "refusal_load_empty_run_unsupported",
        what: "RIVET_LOAD_EMPTY_RUN_UNSUPPORTED: the newest run of a Snowflake full load exported 0 rows",
        codes: &[codes::LOAD_EMPTY_RUN_UNSUPPORTED],
        body: Body::External(External {
            file: "crates/rivet-load-snowflake/src/snowflake.rs",
            test: "each_snowflake_stop_before_the_copy_carries_its_code",
        }),
    };
    RefusalLoadRunNotLoadable => {
        matrix: FailLoud,
        id: "refusal_load_run_not_loadable",
        what: "RIVET_LOAD_RUN_NOT_LOADABLE: the runs to load are not complete under the prefix: no Success manifest, or parts gone",
        codes: &[codes::LOAD_RUN_NOT_LOADABLE, codes::LOAD_SOURCES_SHARED, codes::LOAD_MANIFEST_INCONSISTENT, codes::LOAD_SOURCE_FILE_MISMATCH],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "each_reconcile_refusal_carries_its_code",
        }),
    };
    RefusalLoadRunNotLoadableEachWholeTableStopCarriesItsCode => {
        matrix: FailLoud,
        id: "refusal_load_run_not_loadable__each_whole_table_stop_carries_its_code",
        what: "the condition of row `refusal_load_run_not_loadable`, graded by this body.",
        codes: &[codes::LOAD_RUN_NOT_LOADABLE, codes::LOAD_TARGET_OBJECT_CONFLICT],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "each_whole_table_stop_carries_its_code",
        }),
    };
    RefusalLoadLostPartFull => {
        matrix: FailLoud,
        id: "refusal_load_lost_part__full",
        what: "RIVET_LOAD_RUN_NOT_LOADABLE into ClickHouse: a full export of several parts lost one; two loads name the part, exit 5 and leave the table as it was, and `rivet run`, then load delivers the source.",
        codes: &[codes::LOAD_RUN_NOT_LOADABLE],
        needs: &[Capability::Mode(ExportMode::Full)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_missing_part.rs",
            body: "a_full_load_over_a_lost_part",
            stem: "refusal_load_lost_part_full",
        }),
    };
    RefusalLoadLostPartChunked => {
        matrix: FailLoud,
        id: "refusal_load_lost_part__chunked",
        what: "RIVET_LOAD_RUN_NOT_LOADABLE into ClickHouse: a range-chunked export lost one part; two loads name the part, exit 5 and leave the table as it was, and `rivet run`, then load delivers the source.",
        codes: &[codes::LOAD_RUN_NOT_LOADABLE],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_missing_part.rs",
            body: "a_chunked_load_over_a_lost_part",
            stem: "refusal_load_lost_part_chunked",
        }),
    };
    RefusalLoadLostPartIncremental => {
        matrix: FailLoud,
        id: "refusal_load_lost_part__incremental",
        what: "RIVET_LOAD_RUN_NOT_LOADABLE into ClickHouse: an incremental run lost one part; two loads name the part, exit 5 and leave the table as it was, and a new prefix, `rivet state reset`, `rivet run`, then load delivers the source.",
        codes: &[codes::LOAD_RUN_NOT_LOADABLE],
        needs: &[Capability::Mode(ExportMode::Incremental)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_missing_part.rs",
            body: "an_incremental_load_over_a_lost_part",
            stem: "refusal_load_lost_part_incremental",
        }),
    };
    RefusalLoadLostPartKeysetIncremental => {
        matrix: FailLoud,
        id: "refusal_load_lost_part__keyset_incremental",
        what: "RIVET_LOAD_RUN_NOT_LOADABLE into ClickHouse: a `keyset_incremental` run lost one part; two loads name the part, exit 5 and leave the table as it was, and a new prefix, `rivet state reset`, `rivet run`, then load delivers the source.",
        codes: &[codes::LOAD_RUN_NOT_LOADABLE],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_missing_part.rs",
            body: "a_keyset_incremental_load_over_a_lost_part",
            stem: "refusal_load_lost_part_keyset_incremental",
        }),
    };
    RefusalLoadLostPartResume => {
        matrix: FailLoud,
        id: "refusal_load_lost_part__resume",
        what: "RIVET_LOAD_RUN_NOT_LOADABLE into ClickHouse: a MongoDB `resume: true` run lost one part; two loads name the part, exit 5 and leave the table as it was, and a new prefix, `rivet state reset`, `rivet run`, then load delivers the source.",
        codes: &[codes::LOAD_RUN_NOT_LOADABLE],
        body: Body::External(External {
            file: "tests/live/live_load_missing_part.rs",
            test: "a_resume_export_that_lost_a_part_is_refused_and_walked_out",
        }),
    };
    RefusalLoadShortPartFull => {
        matrix: FailLoud,
        id: "refusal_load_short_part__full",
        what: "RIVET_LOAD_COUNT_MISMATCH into ClickHouse: a part of a full export with a value changed in the bucket is refused before any write; a part that holds fewer rows than its manifest declares is loaded by two loads that count the staged copy, exit 3, drop it and leave the table as it was, and `rivet run`, then load delivers the source.",
        codes: &[codes::LOAD_COUNT_MISMATCH, codes::LOAD_RUN_NOT_LOADABLE],
        needs: &[Capability::Mode(ExportMode::Full)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_missing_part.rs",
            body: "a_full_load_over_a_short_part",
            stem: "refusal_load_short_part_full",
        }),
    };
    RefusalLoadShortPartChunked => {
        matrix: FailLoud,
        id: "refusal_load_short_part__chunked",
        what: "RIVET_LOAD_COUNT_MISMATCH into ClickHouse: a part of a range-chunked export with a value changed in the bucket is refused before any write; a part that holds fewer rows than its manifest declares is loaded by two loads that count the staged copy, exit 3, drop it and leave the table as it was, and `rivet run`, then load delivers the source.",
        codes: &[codes::LOAD_COUNT_MISMATCH, codes::LOAD_RUN_NOT_LOADABLE],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_missing_part.rs",
            body: "a_chunked_load_over_a_short_part",
            stem: "refusal_load_short_part_chunked",
        }),
    };
    RunQualityFailed => {
        matrix: FailLoud,
        id: "run_quality_failed",
        what: "RIVET_RUN_QUALITY_FAILED: an export under its `quality: row_count_min` exits 3 and publishes no `_SUCCESS`",
        codes: &[codes::RUN_QUALITY_FAILED],
        body: Body::External(External {
            file: "tests/live/sec_exit_codes.rs",
            test: "quality_gate_failure_exits_data_integrity_3",
        }),
    };
    RunReconcileMismatch => {
        matrix: FailLoud,
        id: "run_reconcile_mismatch",
        what: "RIVET_RUN_RECONCILE_MISMATCH: `rivet reconcile` over a source that lost a row since the export exits 3",
        codes: &[codes::RUN_RECONCILE_MISMATCH],
        body: Body::External(External {
            file: "tests/live/sec_exit_codes.rs",
            test: "reconcile_mismatch_exits_data_integrity_3",
        }),
    };
    RunRetryWouldDuplicate => {
        matrix: FailLoud,
        id: "run_retry_would_duplicate",
        what: "RIVET_RUN_RETRY_WOULD_DUPLICATE: a transient failure after parts were written, in a mode that cannot tell which rows it delivered, is not retried",
        codes: &[codes::RUN_RETRY_WOULD_DUPLICATE],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/single.rs",
            test: "duplicate_guard_is_typed_data_integrity_exit_3",
        }),
    };
    RunSchemaDrift => {
        matrix: FailLoud,
        id: "run_schema_drift",
        what: "RIVET_RUN_SCHEMA_DRIFT: a column retyped at the source since the stored baseline exits 4 under `on_schema_drift: fail`",
        codes: &[codes::RUN_SCHEMA_DRIFT],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/schema_drift.rs",
            test: "the_chunked_gate_judges_the_catalog_mappings_against_the_stored_baseline",
        }),
    };
    RefusalPlanArtifactStale => {
        matrix: FailLoud,
        id: "refusal_plan_artifact_stale",
        what: "RIVET_PLAN_ARTIFACT_STALE: a plan artifact older than 24 h, or whose cursor snapshot the state no longer matches, applied without `--force`",
        codes: &[codes::PLAN_ARTIFACT_STALE],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/apply_cmd.rs",
            test: "stale_error_without_force_is_rejected",
        }),
    };
    RefusalPlanArtifactStaleCursorDriftDetectedNoPriorState => {
        matrix: FailLoud,
        id: "refusal_plan_artifact_stale__cursor_drift_detected_no_prior_state",
        what: "the condition of row `refusal_plan_artifact_stale`, graded by this body.",
        codes: &[codes::PLAN_ARTIFACT_STALE],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/apply_cmd.rs",
            test: "cursor_drift_detected_no_prior_state",
        }),
    };
    RefusalPlanChunkKeyNull => {
        matrix: FailLoud,
        id: "refusal_plan_chunk_key_null",
        what: "RIVET_PLAN_CHUNK_KEY_NULL: a range or date `chunk_column` with NULL values (also a `--pool --split` key), which every window's predicate would drop",
        codes: &[codes::PLAN_CHUNK_KEY_NULL],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/chunked/detect.rs",
            test: "null_keyed_rows_in_integer_range_bail_not_silently_dropped",
        }),
    };
    RefusalSourceKeysetKeyCoarse => {
        matrix: FailLoud,
        id: "refusal_source_keyset_key_coarse",
        what: "RIVET_SOURCE_KEYSET_KEY_COARSE: a keyset page that ends on the key value it started after (a TIMESTAMP(7..9) key read at microseconds)",
        codes: &[codes::SOURCE_KEYSET_KEY_COARSE],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/keyset/pages.rs",
            test: "a_coarse_key_an_unreadable_key_and_gone_pages_are_refused_by_code",
        }),
    };
    RefusalStateChunkRunUnfinished => {
        matrix: FailLoud,
        id: "refusal_state_chunk_run_unfinished",
        what: "RIVET_STATE_CHUNK_RUN_UNFINISHED: a plain run that meets an unfinished chunk checkpoint run of its export",
        codes: &[codes::STATE_CHUNK_RUN_UNFINISHED],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/repair_cmd.rs",
            test: "a_repair_refuses_an_unfinished_chunk_run_before_the_manifest_check",
        }),
    };
    RefusalDestControlArtifactInvalid => {
        matrix: FailLoud,
        id: "refusal_dest_control_artifact_invalid",
        what: "RIVET_DEST_CONTROL_ARTIFACT_INVALID: a manifest at the prefix that does not parse, or is larger than the control-artifact read cap",
        codes: &[codes::DEST_CONTROL_ARTIFACT_INVALID],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/validate_manifest.rs",
            test: "read_capped_boundary_is_exact",
        }),
    };
    RefusalDestControlArtifactInvalidAMissingOrInvalidReportAndAPrefixWithoutAManifestAreRefusedByCode => {
        matrix: FailLoud,
        id: "refusal_dest_control_artifact_invalid__a_missing_or_invalid_report_and_a_prefix_without_a_manifest_are_refused_by_code",
        what: "the condition of row `refusal_dest_control_artifact_invalid`, graded by this body.",
        codes: &[codes::DEST_CONTROL_ARTIFACT_INVALID],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/repair_cmd.rs",
            test: "a_missing_or_invalid_report_and_a_prefix_without_a_manifest_are_refused_by_code",
        }),
    };
    RefusalSourceKeysetKeyUnordered => {
        matrix: FailLoud,
        id: "refusal_source_keyset_key_unordered",
        what: "RIVET_SOURCE_KEYSET_KEY_UNORDERED: a MongoDB `_id` span a `$gt` seek cannot page over (a NaN at either end, or more than one BSON type bracket) under `page_size` or `parallel`",
        codes: &[codes::SOURCE_KEYSET_KEY_UNORDERED],
        body: Body::External(External {
            file: "crates/rivet-source-mongo/src/source/mongo/mod.rs",
            test: "an_unseekable_id_span_and_an_undecodable_cursor_token_are_refused_by_code",
        }),
    };
    RefusalSourceIdTypesMixed => {
        matrix: FailLoud,
        id: "refusal_source_id_types_mixed",
        what: "RIVET_SOURCE_ID_TYPES_MIXED: a MongoDB `mode: cdc` export whose `load:` keys the view (key columns, or the default `pk: auto` that resolves to `_id`) and whose collection gets `_id` values of a second BSON type after a baseline of one, at the stream open or on the change",
        codes: &[codes::SOURCE_ID_TYPES_MIXED],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_keyed_mongo_cdc_stream_refuses_an_event_of_a_second_id_type",
        }),
    };
    RefusalSourceIdTypesMixedAMongoCdcCheckpointRecordsIdTypesAndAnOldOneStillResumes => {
        matrix: FailLoud,
        id: "refusal_source_id_types_mixed__a_mongo_cdc_checkpoint_records_id_types_and_an_old_one_still_resumes",
        what: "the condition of row `refusal_source_id_types_mixed`, graded by this body.",
        codes: &[codes::SOURCE_ID_TYPES_MIXED],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_mongo_cdc_checkpoint_records_id_types_and_an_old_one_still_resumes",
        }),
    };
    RefusalSourceIdTypesMixedADefaultPkMongoCdcStreamRefusesAnEventOfASecondIdType => {
        matrix: FailLoud,
        id: "refusal_source_id_types_mixed__a_default_pk_mongo_cdc_stream_refuses_an_event_of_a_second_id_type",
        what: "the condition of row `refusal_source_id_types_mixed`, graded by this body.",
        codes: &[codes::SOURCE_ID_TYPES_MIXED],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_default_pk_mongo_cdc_stream_refuses_an_event_of_a_second_id_type",
        }),
    };
    RefusalSourceIdTypesMixedADefaultPkMongoCdcCheckpointRecordsIdTypesAndAnOldOneStillResumes => {
        matrix: FailLoud,
        id: "refusal_source_id_types_mixed__a_default_pk_mongo_cdc_checkpoint_records_id_types_and_an_old_one_still_resumes",
        what: "the condition of row `refusal_source_id_types_mixed`, graded by this body.",
        codes: &[codes::SOURCE_ID_TYPES_MIXED],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_default_pk_mongo_cdc_checkpoint_records_id_types_and_an_old_one_still_resumes",
        }),
    };
    RefusalInitCdcNameTakenAScaffoldNamingAnotherStreamsCheckpointOrDestinationIsRefused => {
        matrix: FailLoud,
        id: "refusal_init_cdc_name_taken__a_scaffold_naming_another_streams_checkpoint_or_destination_is_refused",
        what: "the condition of row `refusal_init_cdc_name_taken`, graded by this body.",
        codes: &[codes::INIT_CDC_NAME_TAKEN],
        body: Body::External(External {
            file: "src/init/mod.rs",
            test: "a_scaffold_naming_another_streams_checkpoint_or_destination_is_refused",
        }),
    };
    RefusalInitNothingExportable => {
        matrix: FailLoud,
        id: "refusal_init_nothing_exportable",
        what: "RIVET_INIT_NOTHING_EXPORTABLE: `rivet init` whose scaffold leaves out every table it found (a CDC init of tables whose names fail the `table:` identifier gate on any engine, an Oracle CDC init of tables LogMiner cannot mine, or a MongoDB init of collections that fail the gate, one table or a schema); refused writing nothing, naming each table and its reason, and another `--mode` (or `--include` of a table it can export) writes a scaffold that runs",
        codes: &[codes::INIT_NOTHING_EXPORTABLE],
        body: Body::External(External {
            file: "src/init/yaml_scaffold/skipped.rs",
            test: "whole_db_cdc_on_mysql_of_only_ungated_tables_leaves_every_one_out_and_is_refused",
        }),
    };
    RefusalInitNothingExportableInitMongoOfOnlyUngatedCollectionsIsRefusedWritingNothing => {
        matrix: FailLoud,
        id: "refusal_init_nothing_exportable__init_mongo_of_only_ungated_collections_is_refused_writing_nothing",
        what: "the condition of row `refusal_init_nothing_exportable`, graded by this body.",
        codes: &[codes::INIT_NOTHING_EXPORTABLE],
        body: Body::External(External {
            file: "tests/live/live_init.rs",
            test: "init_mongo_of_only_ungated_collections_is_refused_writing_nothing",
        }),
    };
    RefusalInitNothingExportableInitMongoCdcOfOnlyUngatedCollectionsIsRefusedWritingNothing => {
        matrix: FailLoud,
        id: "refusal_init_nothing_exportable__init_mongo_cdc_of_only_ungated_collections_is_refused_writing_nothing",
        what: "the condition of row `refusal_init_nothing_exportable`, graded by this body.",
        codes: &[codes::INIT_NOTHING_EXPORTABLE],
        body: Body::External(External {
            file: "tests/live/live_init.rs",
            test: "init_mongo_cdc_of_only_ungated_collections_is_refused_writing_nothing",
        }),
    };
    RefusalInitNothingExportableAnOracleCdcInitOfOnlyUnmineableTablesIsRefusedAndABatchModeRuns => {
        matrix: FailLoud,
        id: "refusal_init_nothing_exportable__an_oracle_cdc_init_of_only_unmineable_tables_is_refused_and_a_batch_mode_runs",
        what: "the condition of row `refusal_init_nothing_exportable`, graded by this body.",
        codes: &[codes::INIT_NOTHING_EXPORTABLE],
        body: Body::External(External {
            file: "tests/live/live_init_delta.rs",
            test: "an_oracle_cdc_init_of_only_unmineable_tables_is_refused_and_a_batch_mode_runs",
        }),
    };
    RefusalInitConfigExists => {
        matrix: FailLoud,
        id: "refusal_init_config_exists",
        what: "RIVET_INIT_CONFIG_EXISTS: `rivet init -o <path>` over a config already at the path; the scaffold is written only beside it (`-o <new-path>`) or after the old one is moved aside",
        codes: &[codes::INIT_CONFIG_EXISTS],
        body: Body::External(External {
            file: "src/init/mod.rs",
            test: "init_stops_carry_their_codes",
        }),
    };
    RefusalLoadSplitGenerationsMixed => {
        matrix: FailLoud,
        id: "refusal_load_split_generations_mixed",
        what: "RIVET_LOAD_SPLIT_GENERATIONS_MIXED: a Full load over a `--pool --split` prefix whose parts span more than one split generation (a plain snapshot beside split units, two bottom or top windows, or interior bounds that do not tile); the load runs only from a fresh prefix or after the stale generation is cleared",
        codes: &[codes::LOAD_SPLIT_GENERATIONS_MIXED],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/manifest/census.rs",
            test: "ensure_single_generation_refuses_a_mixed_and_a_non_tiling_selection",
        }),
    };
    RefusalLoadSpecMissing => {
        matrix: FailLoud,
        id: "refusal_load_spec_missing",
        what: "RIVET_LOAD_SPEC_MISSING: `rivet load` for an export whose column types no run recorded in the state DB; the load runs only after `rivet run` for that export",
        codes: &[codes::LOAD_SPEC_MISSING],
        body: Body::External(External {
            file: "src/preflight/mod.rs",
            test: "an_unknown_target_and_an_export_with_no_recorded_spec_are_refused_by_code",
        }),
    };
    AResumeOverACompletePrefixIsRefused => {
        matrix: FailLoud,
        id: "a_resume_over_a_complete_prefix_is_refused",
        what: "`--resume` over a complete prefix is refused by code, never re-run silently",
        codes: &[codes::DEST_ALREADY_COMPLETE],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/finalize.rs",
            test: "the_resume_gate_and_needs_run_follow_the_prefix_verdict",
        }),
    };
    APartShortOfItsCountedRowsIsAnIntegrityStop => {
        matrix: FailLoud,
        id: "a_part_short_of_its_counted_rows_is_an_integrity_stop",
        what: "a written part short of its counted rows is an integrity stop by code, never a delivered part",
        codes: &[codes::DEST_PART_ROWS_MISMATCH],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/validate.rs",
            test: "a_part_short_of_its_counted_rows_is_an_integrity_stop_by_code",
        }),
    };
    AnUnsupportedBackendOperationIsAnInternalInvariant => {
        matrix: FailLoud,
        id: "an_unsupported_backend_operation_is_an_internal_invariant",
        what: "an operation the destination backend does not support stops as an internal invariant by code",
        codes: &[codes::INTERNAL_DEST_INVARIANT],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/destination/mod.rs",
            test: "an_unsupported_backend_operation_is_an_internal_invariant",
        }),
    };
    ALoadInvariantBreachIsAnInternalStop => {
        matrix: FailLoud,
        id: "a_load_invariant_breach_is_an_internal_stop",
        what: "a compact or re-baseline flag on a warehouse that never compacts stops as an internal load invariant",
        codes: &[codes::INTERNAL_LOAD_INVARIANT],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_compact_or_rebaseline_flag_on_a_warehouse_that_never_compacts_is_an_internal_stop",
        }),
    };
    ARunInvariantBreachIsAnInternalStop => {
        matrix: FailLoud,
        id: "a_run_invariant_breach_is_an_internal_stop",
        what: "a row count past what the state store counts stops as an internal run invariant",
        codes: &[codes::INTERNAL_RUN_INVARIANT],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/unit_driver.rs",
            test: "a_row_count_past_what_the_state_store_counts_is_refused",
        }),
    };
    ASourceInvariantBreachIsAnInternalStop => {
        matrix: FailLoud,
        id: "a_source_invariant_breach_is_an_internal_stop",
        what: "a replication protocol invariant or a poisoned transaction stops as an internal source invariant",
        codes: &[codes::INTERNAL_SOURCE_INVARIANT],
        body: Body::External(External {
            file: "crates/rivet-source-pg/src/source/postgres/pgoutput.rs",
            test: "protocol_invariants_and_a_poisoned_transaction_carry_their_codes",
        }),
    };
    ADamagedSpillIsAnInternalStop => {
        matrix: FailLoud,
        id: "a_damaged_spill_is_an_internal_stop",
        what: "a spill refusal stops as an internal spill failure by code",
        codes: &[codes::INTERNAL_SPILL],
        body: Body::External(External {
            file: "crates/rivet-source/src/source/cdc/spill.rs",
            test: "spill_refusals_carry_their_codes",
        }),
    };
    AStateInvariantBreachIsAnInternalStop => {
        matrix: FailLoud,
        id: "a_state_invariant_breach_is_an_internal_stop",
        what: "an empty state path or a refused state connection stops as an internal state invariant",
        codes: &[codes::INTERNAL_STATE_INVARIANT],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/mod.rs",
            test: "an_empty_path_and_a_refused_state_connection_carry_their_codes",
        }),
    };
    ATypeBuilderBreachIsAnInternalStop => {
        matrix: FailLoud,
        id: "a_type_builder_breach_is_an_internal_stop",
        what: "a wire value no override can read ends as an internal type-builder stop, never a NULL",
        codes: &[codes::INTERNAL_TYPE_BUILDER],
        body: Body::External(External {
            file: "crates/rivet-source-mssql/src/mssql/arrow_convert.rs",
            test: "a_foreign_cell_in_a_native_column_is_an_internal_stop",
        }),
    };
    AValueConverterBreachIsAnInternalStop => {
        matrix: FailLoud,
        id: "a_value_converter_breach_is_an_internal_stop",
        what: "a checksum mismatch or a malformed manifest hash stops as an internal value-converter failure",
        codes: &[codes::INTERNAL_VALUE_CONVERTER],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/value_readback.rs",
            test: "a_checksum_mismatch_and_a_malformed_manifest_hash_carry_their_codes",
        }),
    };
    ALoadCopyThatLosesRowsIsRefused => {
        matrix: FailLoud,
        id: "a_load_copy_that_loses_rows_is_refused",
        what: "a table rename that loses rows is refused by code before anything is appended",
        codes: &[codes::LOAD_COPY_COUNT_MISMATCH],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_rename_that_loses_rows_is_reported",
        }),
    };
    ALoadCountMismatchIsRefused => {
        matrix: FailLoud,
        id: "a_load_count_mismatch_is_refused",
        what: "a load whose delta count does not match the warehouse is refused by code, never reported as loaded",
        codes: &[codes::LOAD_COUNT_MISMATCH],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "cdc_delta_mismatch_bails_without_view",
        }),
    };
    ALoadStagingObjectThatIsUnsafeIsRefused => {
        matrix: FailLoud,
        id: "a_load_staging_object_that_is_unsafe_is_refused",
        what: "an over-budget file or a broken part in a load staging area is refused by code",
        codes: &[codes::LOAD_STAGING_OBJECT_UNSAFE],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/partition_budget.rs",
            test: "an_over_budget_file_and_a_broken_part_carry_their_codes",
        }),
    };
    AWarehouseAnswerRivetCannotReadIsRefused => {
        matrix: FailLoud,
        id: "a_warehouse_answer_rivet_cannot_read_is_refused",
        what: "a warehouse answer in a shape rivet does not read is refused by code, never guessed",
        codes: &[codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE],
        body: Body::External(External {
            file: "crates/rivet-load-bigquery/src/bq_rest.rs",
            test: "each_bigquery_answer_carries_its_code",
        }),
    };
    ACorruptCdcCheckpointIsRefusedByCode => {
        matrix: FailLoud,
        id: "a_corrupt_cdc_checkpoint_is_refused_by_code",
        what: "a corrupt or hollow CDC checkpoint is refused by code under its failure class, never read as absent",
        codes: &[codes::SOURCE_CDC_CHECKPOINT_INVALID],
        body: Body::External(External {
            file: "crates/rivet-source-mongo/src/source/mongo/cdc.rs",
            test: "an_unrecognised_resume_token_checkpoint_is_refused_by_code",
        }),
    };
    ACorruptCdcCheckpointIsRefusedByCodeARecordedFileAnchorThatIsGoneIsRefusedAndAFirstRunIsNot => {
        matrix: FailLoud,
        id: "a_corrupt_cdc_checkpoint_is_refused_by_code__a_recorded_file_anchor_that_is_gone_is_refused_and_a_first_run_is_not",
        what: "the condition of row `a_corrupt_cdc_checkpoint_is_refused_by_code`, graded by this body.",
        codes: &[codes::SOURCE_CDC_CHECKPOINT_INVALID],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/cdc_job.rs",
            test: "a_recorded_file_anchor_that_is_gone_is_refused_and_a_first_run_is_not",
        }),
    };
    APlannerProbeThatCannotBeReadIsRefused => {
        matrix: FailLoud,
        id: "a_planner_probe_that_cannot_be_read_is_refused",
        what: "a planner probe bound that cannot be rendered on a non-empty table is refused by code",
        codes: &[codes::SOURCE_PROBE_UNREADABLE],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/chunked/detect.rs",
            test: "unrenderable_bound_on_a_non_empty_table_is_an_error",
        }),
    };
    AChunkRunWithoutASourceIsNotResumedPastANewerRun => {
        matrix: FailLoud,
        id: "a_chunk_run_without_a_source_is_not_resumed_past_a_newer_run",
        what: "a chunk run that recorded no source is not resumed past a run that finished after it",
        codes: &[codes::STATE_CHUNK_RUN_SUPERSEDED],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/cursor.rs",
            test: "a_chunk_run_that_recorded_no_source_is_not_resumed_past_a_run_that_finished_after_it",
        }),
    };
    AFullLoadTableWithOtherColumnsIsRefusedUntouched => {
        matrix: FailLoud,
        id: "a_full_load_table_with_other_columns_is_refused_untouched",
        what: "a full load into a table whose columns differ from the export is refused by code and leaves the table untouched",
        codes: &[codes::LOAD_ADOPTION_COLUMN_MISMATCH],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_full_load_table_with_other_columns_is_refused_untouched",
        }),
    };
    AChunkRunWithNoRecordedOwnerIsRefusedByCode => {
        matrix: FailLoud,
        id: "a_chunk_run_with_no_recorded_owner_is_refused_by_code",
        what: "a v33 state file whose chunk run recorded no source, with two sources under the name, is refused by code on resume",
        codes: &[codes::STATE_CHUNK_RUN_OWNER_UNKNOWN],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/migrations.rs",
            test: "a_v33_state_file_with_an_unowned_chunk_run_and_two_sources_is_refused_by_code_on_resume",
        }),
    };
    AChunkRunWithNoRecordedOwnerIsRefusedWhileTheNameHasTwoSources => {
        matrix: FailLoud,
        id: "a_chunk_run_with_no_recorded_owner_is_refused_by_code__while_the_name_has_two_sources",
        what: "the condition of row `a_chunk_run_with_no_recorded_owner_is_refused_by_code`, graded by this body.",
        codes: &[codes::STATE_CHUNK_RUN_OWNER_UNKNOWN],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/cursor.rs",
            test: "a_chunk_run_that_recorded_no_source_is_refused_while_the_name_has_two_sources",
        }),
    };
    AChunkRunWithNoRecordedOwnerIsUnfinishedForTheOnlySource => {
        matrix: FailLoud,
        id: "a_chunk_run_with_no_recorded_owner_is_refused_by_code__unfinished_for_the_only_source",
        what: "the condition of row `a_chunk_run_with_no_recorded_owner_is_refused_by_code`, graded by this body.",
        codes: &[codes::STATE_CHUNK_RUN_OWNER_UNKNOWN],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/cursor.rs",
            test: "a_chunk_run_that_recorded_no_source_is_unfinished_for_the_only_source",
        }),
    };
    AnIncrementalCursorOnANanosecondTimestampIsRefused => {
        matrix: FailLoud,
        id: "an_incremental_cursor_on_a_nanosecond_timestamp_is_refused_before_it_re_exports",
        what: "an incremental cursor on a nanosecond timestamp is refused by code before it re-exports",
        codes: &[codes::SOURCE_CURSOR_FINER_THAN_MICROSECOND],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "an_incremental_cursor_on_a_nanosecond_timestamp_is_refused_before_it_re_exports",
        }),
    };
    AFailedValidationExitsByItsCode => {
        matrix: FailLoud,
        id: "a_failed_validation_exits_by_its_code",
        what: "a run whose validation fails gives the exit and code `rivet validate` gives",
        codes: &[codes::VALIDATE_FAILED],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/job/gates.rs",
            test: "run_validate_gate_gives_the_exit_rivet_validate_gives",
        }),
    };
    FullExportRoundTripsAzureMysql => {
        matrix: Destination,
        id: "full_export_round_trips_and_reads_back_azure_mysql",
        what: "an export LANDS at the destination and reads back COMPLETE on the Azure emulator over mysql: the account/key/endpoint config shape, the blob naming, and a read-back that downloads every blob and sums rows (the same reader as live_azure_multipart.rs). Twin on postgres: stand_dest_azure_postgres.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/chunking_stand.rs",
            test: "stand_dest_azure_mysql",
        }),
    };
    NamedCredentialGcsFileIsNoKey => {
        matrix: Destination,
        id: "named_credential_never_falls_back_to_an_ambient_identity_gcs_file_is_no_key",
        what: "a GCS `credentials_file` the config NAMES that is no usable key (a directory, an empty or malformed file, a JSON that is no service-account, impersonated or external-account key) is `RIVET_DEST_CREDENTIALS_INVALID`, a missing file `RIVET_CONFIG_SECRET_UNSET`, both raised before any operator or network request exists, never an ambient identity. Twin config cells in crates/rivet-config/src/config/tests/credential_file.rs pin the beside-the-config anchoring.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/destination/gcs.rs",
            test: "a_named_credentials_file_that_is_no_key_is_refused_before_any_identity_is_built",
        }),
    };
    NamedCredentialS3AmbientProfile => {
        matrix: Destination,
        id: "named_credential_never_falls_back_to_an_ambient_identity_s3_ambient_profile",
        what: "a named S3 `aws_profile` that is missing, overridden by another ambient AWS_PROFILE, or holds no static keys or web-identity role is `RIVET_DEST_CREDENTIALS_INVALID` before any request; siblings in crates/rivet-delivery/tests/s3_named_profile.rs; a named access_key_env / secret_key_env that is unset is refused by read_credential_env.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/tests/s3_named_profile.rs",
            test: "an_ambient_aws_profile_that_differs_is_refused_before_any_request",
        }),
    };
    NamedCredentialAzureMissingKeyEnv => {
        matrix: Destination,
        id: "named_credential_never_falls_back_to_an_ambient_identity_azure_missing_key_env",
        what: "an Azure destination whose named `account_key_env` variable is unset is refused with an error, never an ambient identity.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/destination/azure.rs",
            test: "azure_destination_account_key_env_missing_var_errors",
        }),
    };
    OneNamedCredentialBigqueryLoad => {
        matrix: Destination,
        id: "one_named_credential_signs_every_leg_bigquery_load",
        what: "a destination that names one credential signs every leg of the run with it: the GCS files leg and the BigQuery load use the same `credentials_file` key. Twin a_named_key_beside_a_static_bigquery_token_is_refused_by_code; neighbour a_destination_with_no_named_key_loads_as_the_ambient_identity_or_the_static_token pins the unnamed destination.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/bigquery.rs",
            test: "a_bigquery_load_signs_with_the_destinations_named_key",
        }),
    };
    OneNamedCredentialS3ProfileBesideKeys => {
        matrix: Destination,
        id: "one_named_credential_signs_every_leg_s3_profile_beside_keys",
        what: "a named S3 `aws_profile` beside access_key_env and secret_key_env is refused by RIVET_CONFIG_DESTINATION_AUTH_INVALID before any request instead of one identity silently winning; neighbour an_s3_profile_alone_signs_with_the_profile.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_destination_credential.rs",
            test: "an_s3_profile_beside_env_keys_is_refused",
        }),
    };
    RemoteEndpointNeedsTheOptIn => {
        matrix: Destination,
        id: "remote_endpoint_needs_the_opt_in",
        what: "a cloud destination whose `endpoint` names a remote host is refused by RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE before any request until the config says `allow_remote_endpoint: true`; then S3, GCS and Azure each get every row over https under a private CA named by `ca_file`, and without the CA nothing is delivered. Neighbour a_plain_http_store_at_a_remote_name_needs_its_own_opt_in: `http://` also needs `allow_plaintext: true`.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_destination_credential.rs",
            test: "a_store_at_a_remote_name_is_written_only_where_the_config_allows_it",
        }),
    };
    RangeSplitResumeAfterSourceGrowth => {
        matrix: PoolSplit,
        also: &[Matrix::CliFlag],
        id: "range_split_resume_after_source_growth",
        flag: "--split",
        what: "`rivet apply --pool N --split` splits a dominant export into range sub-exports. GOOD data (dense contiguous key): crash a unit mid-chunk (chunk_export error hook), GROW the source +50%, resume. Every ORIGINAL id must be declared by the manifest: reconstruct rebuilds the exact partition, never a re-sample. RED-proven vs the reconstruct mutant (growth shifts the re-sampled boundary, so the chunk-plan fingerprint aborts with reconstruct disabled). Every live pool-split body then adds a Failed manifest copy whose parts are gone and requires `validate --depth full` to exit 0.",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "a_split_over_a_grown_source_resumes_whole",
            stem: "stand_pool_split_resume_grows",
        }),
    };
    RangeSplitJunkGappyKey => {
        matrix: PoolSplit,
        id: "range_split_junk_gappy_key",
        what: "JUNK data (a gappy key: two dense blocks separated by a hole the interior split boundaries fall into, below the sparse floor so the split is not refused). --pool --split, crash, grow, resume: the split survives a gappy key with no gap or dup. It also grows, so it too bites the reconstruct mutant.",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "a_split_over_a_gappy_key_resumes_whole",
            stem: "stand_pool_split_gappy_key",
        }),
    };
    KeysetSplitCrashResumeCompletes => {
        matrix: PoolSplit,
        id: "keyset_split_crash_resume_completes",
        what: "chunk_by_key (keyset) IS splittable; the split window is applied at the shared build_plan seam (wrap_key_range), so it composes with the keyset runner. --pool --split, crash a unit (after_keyset_page PANIC: the keyset runner has no chunk_export hook), grow, resume: every original id declared. Proves keyset pool-split works END-TO-END across a crash. Does NOT isolate the reconstruct mutant (only panic hooks, so no completed unit survives to misalign a re-sample); that guarantee is the reconstruct_* rows'.",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "a_keyset_split_recovers_from_a_crash",
            stem: "stand_pool_split_keyset_recovers_a_crash",
        }),
    };
    SplitRunWithParallelUnitsResumedAndLoaded => {
        matrix: PoolSplit,
        id: "split_parallel_units_crash_resume_load",
        what: "`apply --pool 2 --split` whose units each run `parallel: 2`, range and keyset: a unit fails, `rivet load` then serves none of the table, and `--resume` and a load bring ClickHouse every row once",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_apply_pool_stops.rs", body: "a_split_run_with_parallel_units_is_resumed_and_loaded_whole", stem: "a_split_run_with_parallel_units_is_resumed_and_loaded_whole" }),
    };
    WholeApplyKilledIsFinished => {
        matrix: PoolSplit,
        id: "whole_apply_killed",
        what: "the whole `rivet apply` of three exports killed by SIGKILL between a part and its manifest, by waves, under `--pool` and under `--pool --split` (not on MongoDB, which cannot split): the same command, with `--resume` and without it, delivers every table once",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_apply_pool_stops.rs", body: "a_whole_apply_killed_is_finished_by_the_same_command", stem: "a_whole_apply_killed_is_finished_by_the_same_command" }),
    };
    PlanWhoseApplyDiedIsAppliedAgain => {
        matrix: PoolSplit,
        id: "plan_whose_apply_died_applied_again",
        what: "`rivet apply <plan>` that died after its first part: the same plan applied again delivers every row once, and a third apply names the run that applied it and writes nothing",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_apply_pool_stops.rs", body: "a_plan_whose_apply_died_is_applied_again", stem: "a_plan_whose_apply_died_is_applied_again" }),
    };
    PooledLoadOfSeveralTables => {
        matrix: PoolSplit,
        id: "pooled_load_of_several_tables",
        what: "`rivet load --pool 3` of three tables into ClickHouse, one missing a staged part: that one fails alone and is not served, the other two hold their source, and after a new export the same command serves all three",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_apply_pool_stops.rs", body: "a_pooled_load_of_several_tables_serves_each_or_fails_it_alone", stem: "a_pooled_load_of_several_tables_serves_each_or_fails_it_alone" }),
    };
    ReconstructSurvivesAdjacentCrashes => {
        matrix: PoolSplit,
        id: "reconstruct_survives_adjacent_crashes",
        what: "TWO adjacent units hard-crash (no manifest): reconstruct must rebuild the FULL partition, never truncate. A leading gap must not answer None and re-sample (silent loss); an interior gap must not become an open-ended unit that re-covers a survivor (silent dup).",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/split.rs",
            test: "reconstruct_covers_a_leading_adjacent_crash_instead_of_re_sampling",
        }),
    };
    ReconstructSurvivesAdjacentCrashesReconstructFillsAnInteriorAdjacentCrashWithoutOverlappingASurvivor => {
        matrix: PoolSplit,
        id: "reconstruct_survives_adjacent_crashes__reconstruct_fills_an_interior_adjacent_crash_without_overlapping_a_survivor",
        what: "the condition of row `reconstruct_survives_adjacent_crashes`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/split.rs",
            test: "reconstruct_fills_an_interior_adjacent_crash_without_overlapping_a_survivor",
        }),
    };
    FillSynthesizedUnitRunsFreshNotStaleCheckpoint => {
        matrix: PoolSplit,
        id: "fill_synthesized_unit_runs_fresh_not_stale_checkpoint",
        what: "A unit whose window was SYNTHESIZED by the adjacent-crash fill must run FRESH, never resume its stale per-unit checkpoint against the changed window (keyset would silently dup or lose; chunked would loudly bail). This includes the OPEN TAIL after a trailing adjacent crash: it widens with no filled hole, and the parallel keyset runner would skip the done hi=None range, so the tail is marked fresh iff its ordinal left no manifest. An exactly recovered single crash still resumes. The interior-fill half is asserted by `reconstruct_fills_an_interior_adjacent_crash_without_overlapping_a_survivor`.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/split.rs",
            test: "reconstruct_runs_the_open_tail_fresh_after_a_trailing_adjacent_crash",
        }),
    };
    FillSynthesizedUnitRunsFreshNotStaleCheckpointReconstructKeepsCheckpointForAnExactlyRecoveredSingleCrash => {
        matrix: PoolSplit,
        id: "fill_synthesized_unit_runs_fresh_not_stale_checkpoint__reconstruct_keeps_checkpoint_for_an_exactly_recovered_single_crash",
        what: "the condition of row `fill_synthesized_unit_runs_fresh_not_stale_checkpoint`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/split.rs",
            test: "reconstruct_keeps_checkpoint_for_an_exactly_recovered_single_crash",
        }),
    };
    ValidatePresenceCoversEverySplitUnit => {
        matrix: PoolSplit,
        id: "validate_presence_covers_every_split_unit",
        what: "rivet validate must presence- and size-check EVERY split unit's parts, not just the canonical (last-writer) manifest, else a missing part of a non-last unit is invisible (silent loss, the trust oracle passes).",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/validate_manifest.rs",
            test: "verify_over_a_split_prefix_catches_a_missing_non_last_unit_part",
        }),
    };
    ValidateValueChecksumCoversEverySplitUnit => {
        matrix: PoolSplit,
        id: "validate_value_checksum_covers_every_split_unit",
        what: "The Form-B value-checksum and per-part row-count re-read must cover EVERY split unit, not just the canonical, else a value corruption or row mis-count in a non-last unit silently passes. The fold takes same-family split-window siblings and excludes foreign and plain ones.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/value_readback.rs",
            test: "split_unit_manifests_folds_every_same_family_split_sibling",
        }),
    };
    ValidateValueChecksumCoversEverySplitUnitSplitUnitManifestsLeavesAPlainExportsHistoryAlone => {
        matrix: PoolSplit,
        id: "validate_value_checksum_covers_every_split_unit__split_unit_manifests_leaves_a_plain_exports_history_alone",
        what: "A plain export's older copy of the same family is not a split unit and is not folded into the re-read.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/value_readback.rs",
            test: "split_unit_manifests_leaves_a_plain_exports_history_alone",
        }),
    };
    ValidateIgnoresACollectedFailedUnit => {
        matrix: PoolSplit,
        id: "validate_ignores_a_collected_failed_unit",
        what: "A Failed or Interrupted attempt of a unit whose parts gc collected must not fail `validate --depth full` on a prefix whose successes are whole: the re-read folds only Success units of the export's own family. The live rows above assert the same over a finished split prefix on every engine that splits.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/value_readback.rs",
            test: "split_unit_manifests_skips_a_failed_sibling_attempt",
        }),
    };
    AForeignFamilyUnitNeverTilesTheRange => {
        matrix: PoolSplit,
        id: "a_foreign_family_unit_never_tiles_the_range",
        what: "The completed-unit tiling of a --pool --split prefix counts only Success units of the export's own family: a foreign export sharing the prefix neither fills a gap (a _SUCCESS over missing rows) nor breaks a whole tiling (a false refusal).",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/split.rs",
            test: "a_foreign_family_unit_does_not_fill_a_gap_in_the_tiling",
        }),
    };
    AForeignFamilyUnitNeverTilesTheRangeAForeignFamilyUnitDoesNotBreakAWholeTiling => {
        matrix: PoolSplit,
        id: "a_foreign_family_unit_never_tiles_the_range__a_foreign_family_unit_does_not_break_a_whole_tiling",
        what: "the condition of row `a_foreign_family_unit_never_tiles_the_range`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/split.rs",
            test: "a_foreign_family_unit_does_not_break_a_whole_tiling",
        }),
    };
    LoadFullSelectsEverySplitUnit => {
        matrix: PoolSplit,
        id: "load_full_selects_every_split_unit",
        what: "rivet load in Full (replace) mode must select ALL units of the split snapshot, the newest run of each, not the single latest manifest, else N-1 units are silently dropped.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "latest_full_over_a_split_family_selects_every_unit_not_just_the_last",
        }),
    };
    LoadFullSelectsEverySplitUnitLatestFullOverASplitFamilyTakesTheNewestRunPerUnit => {
        matrix: PoolSplit,
        id: "load_full_selects_every_split_unit__latest_full_over_a_split_family_takes_the_newest_run_per_unit",
        what: "the condition of row `load_full_selects_every_split_unit`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "latest_full_over_a_split_family_takes_the_newest_run_per_unit",
        }),
    };
    LoadFullRefusesAMixedGenerationPrefix => {
        matrix: PoolSplit,
        id: "load_full_refuses_a_mixed_generation_prefix",
        what: "A Full load whose selection mixes TWO split generations (a reused prefix, a changed unit count, a split toggled on or off) would DUPLICATE rows and the count gate cannot catch it, so select_runs refuses. A count of one bottom and one top is not enough: an equal-count mix with an older interior unit leaves a GAP and an OVERLAP, so a tiling check refuses it too, and one coherent generation loads.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "select_runs_full_refuses_a_mixed_generation_split_prefix",
        }),
    };
    LoadFullRefusesAMixedGenerationPrefixSelectRunsFullRefusesAnEqualCountSplitGenerationWithAnInteriorHole => {
        matrix: PoolSplit,
        id: "load_full_refuses_a_mixed_generation_prefix__select_runs_full_refuses_an_equal_count_split_generation_with_an_interior_hole",
        what: "the condition of row `load_full_refuses_a_mixed_generation_prefix`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "select_runs_full_refuses_an_equal_count_split_generation_with_an_interior_hole",
        }),
    };
    LoadFullRefusesAMixedGenerationPrefixSelectRunsFullAcceptsOneCoherentSplitGeneration => {
        matrix: PoolSplit,
        id: "load_full_refuses_a_mixed_generation_prefix__select_runs_full_accepts_one_coherent_split_generation",
        what: "the condition of row `load_full_refuses_a_mixed_generation_prefix`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "select_runs_full_accepts_one_coherent_split_generation",
        }),
    };
    LoadFullRefusesAMixedGenerationPrefixAPlainSnapshotOrASecondTopWindowIsRefusedAsASecondGeneration => {
        matrix: PoolSplit,
        id: "load_full_refuses_a_mixed_generation_prefix__a_plain_snapshot_or_a_second_top_window_is_refused_as_a_second_generation",
        what: "A split toggled on or off: a plain snapshot beside a complete split generation, or a second top window, is refused as a second generation.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/manifest/census.rs",
            test: "a_plain_snapshot_or_a_second_top_window_is_refused_as_a_second_generation",
        }),
    };
    SplitRefusesAnUnsplittableExportLoudly => {
        matrix: PoolSplit,
        id: "split_refuses_an_unsplittable_export_loudly",
        what: "Split declines what it cannot cut correctly (incremental cursor_column, append-only keyset_incremental, CDC, an engine that refuses range_split) on the FRESH path and on resume, where reconstruct must not resurrect a now-unsplittable split.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/split.rs",
            test: "incremental_and_cdc_exports_are_not_splittable",
        }),
    };
    SplitRefusesAnUnsplittableExportLoudlyReconstructRefusesToResurrectANowUnsplittableExportOnResume => {
        matrix: PoolSplit,
        id: "split_refuses_an_unsplittable_export_loudly__reconstruct_refuses_to_resurrect_a_now_unsplittable_export_on_resume",
        what: "the condition of row `split_refuses_an_unsplittable_export_loudly`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/split.rs",
            test: "reconstruct_refuses_to_resurrect_a_now_unsplittable_export_on_resume",
        }),
    };
    SplitRefusesAnUnsplittableExportLoudlyTheRangeSplitIsDeclinedExactlyWhereTheSeamRefuses => {
        matrix: PoolSplit,
        id: "split_refuses_an_unsplittable_export_loudly__the_range_split_is_declined_exactly_where_the_seam_refuses",
        what: "the condition of row `split_refuses_an_unsplittable_export_loudly`, graded by this body.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/split.rs",
            test: "the_range_split_is_declined_exactly_where_the_seam_refuses",
        }),
    };
    ChunkingKeysetAutoNonIntPkMysqlVarcharPk => {
        matrix: Chunking,
        id: "keyset_auto_non_int_pk__mysql_varchar_pk",
        what: "MySQL: `mode: chunked` with no `chunk_column` over a VARCHAR primary key pages by that key and delivers the source's key set exactly, over several pages.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset.rs",
            test: "keyset_varchar_pk_roundtrips_full_keyset_across_pages",
        }),
    };
    ChunkingKeysetAutoNonIntPkMongoId => {
        matrix: Chunking,
        id: "keyset_auto_non_int_pk__mongo_id",
        what: "MongoDB: a `page_size` export pages by `_id` across several pages; every document arrives once, with the `document` column.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo.rs",
            test: "mongo_batch_keyset_no_loss_or_dup",
        }),
    };
    ChunkingKeysetExplicitChunkByKeyPostgresUuid => {
        matrix: Chunking,
        id: "keyset_explicit_chunk_by_key__postgres_uuid",
        what: "PostgreSQL: explicit `chunk_by_key:` on a UUID primary key delivers the source's uuid set exactly, over several pages.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset.rs",
            test: "keyset_pg_uuid_pk_via_explicit_chunk_by_key_roundtrips_full_set",
        }),
    };
    ChunkingKeysetExplicitChunkByKeyMssqlNonPkUniqueIndex => {
        matrix: Chunking,
        id: "keyset_explicit_chunk_by_key__mssql_non_pk_unique_index",
        what: "SQL Server: explicit `chunk_by_key:` on a unique NOT NULL column that is not the primary key is accepted and writes 3 parts for 6 rows at page size 2.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mssql_chunked.rs",
            test: "mssql_keyset_on_non_pk_unique_index",
        }),
    };
    ChunkingKeysetExplicitChunkByKeyOracleBareNumberPk => {
        matrix: Chunking,
        id: "keyset_explicit_chunk_by_key__oracle_bare_number_pk",
        what: "Oracle: explicit `chunk_by_key:` on a bare NUMBER primary key delivers every row once across pages.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "keyset_over_a_bare_number_pk_reads_every_row_once",
        }),
    };
    ChunkingKeysetResumeTwoRun => {
        matrix: Chunking,
        also: &[Matrix::Resilience],
        id: "keyset_resume_two_run",
        what: "`keyset_incremental` with a checkpoint, over a text key and an integer key: an unchanged re-run adds no row and the run after an insert adds only the new keys, each once; the manifest copies sum to the source. On MongoDB the same for `page_size` with `resume: true` over an integer `_id`.",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset.rs",
            body: "keyset_resume_reads_only_new_keys",
            stem: "keyset_resume_two_run",
        }),
    };
    ChunkingKeysetCompositePrimaryKey => {
        matrix: Chunking,
        id: "keyset_composite_primary_key",
        what: "`chunk_by_key: [a, b]` on a composite primary key pages the table by the key tuple, more than one page, every row once (DuckDB).",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_composite.rs",
            body: "composite_key_pages_every_row_once",
            stem: "composite_key_pages_every_row_once",
        }),
    };
    ChunkingKeysetCompositeResumeAfterCrash => {
        matrix: Chunking,
        id: "keyset_composite_resume_after_crash",
        what: "`chunk_by_key: [a, b]` with `chunk_checkpoint`: a run killed after a page resumes to every row once.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_composite.rs",
            body: "composite_key_resume_after_a_crash_is_exact",
            stem: "composite_key_resume_after_a_crash_is_exact",
        }),
    };
    ChunkingKeysetCompositeParallel => {
        matrix: Chunking,
        id: "keyset_composite_parallel",
        what: "`chunk_by_key: [a, b]` with `parallel:` runs more than one range worker and reads every row once.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_composite.rs",
            body: "composite_key_parallel_reads_every_row_once",
            stem: "composite_key_parallel_reads_every_row_once",
        }),
    };
    ChunkingKeysetCompositeParallelResumeAfterCrash => {
        matrix: Chunking,
        id: "keyset_composite_parallel_resume_after_crash",
        what: "`chunk_by_key: [a, b]` with `parallel:` and `chunk_checkpoint`: a run killed after its first range commits resumes to every row once.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_composite.rs",
            body: "composite_key_parallel_resume_after_a_crash_is_exact",
            stem: "composite_key_parallel_resume_after_a_crash_is_exact",
        }),
    };
    ChunkingKeysetParallelFanout => {
        matrix: Chunking,
        also: &[Matrix::CrossConfig],
        id: "keyset_parallel_fanout",
        what: "`chunk_by_key` with `parallel:` (on MongoDB `page_size` with `parallel:`) delivers every key exactly once over several key ranges on at most two connections more than its workers.",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_parallel.rs",
            body: "parallel_keyset_fans_out_and_reads_every_key",
            stem: "keyset_parallel_fanout",
        }),
    };
    ChunkingPauseAfterTheRead => {
        matrix: Chunking,
        id: "pause_after_the_read",
        what: "`tuning.throttle_ms` with `chunk_by_key` or `chunk_column`: the pause falls between chunks, so a chunk whose pauses add up past the source's limit on an open read still delivers every row.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_parallel.rs",
            body: "a_chunk_rests_after_its_read_not_inside_it",
            stem: "pause_after_the_read",
        }),
    };
    ChunkingKeysetParallelSamplerBoundedEveryDialect => {
        matrix: Chunking,
        id: "keyset_parallel_sampler_bounded__every_dialect",
        what: "Offline, over `SqlEngine::ALL`: the range sampler reads by first-row seeks alone and lands on the same boundaries for number and text keys.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/keyset/boundaries.rs",
            test: "every_dialect_samples_by_seeks_to_the_same_boundaries",
        }),
    };
    ChunkingKeysetParallelSamplerBoundedPostgresTuplesRead => {
        matrix: Chunking,
        id: "keyset_parallel_sampler_bounded__postgres_tuples_read",
        what: "PostgreSQL: a parallel composite-key export reads at most 1.2 tuples per row, so the sampler does not scan the table (#1059).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_parallel.rs",
            test: "parallel_keyset_sampler_reads_a_bounded_number_of_rows_postgres",
        }),
    };
    ChunkingKeysetParallelSamplerStatementTimeoutPostgresCount => {
        matrix: Chunking,
        id: "keyset_parallel_sampler_statement_timeout__postgres_count",
        what: "PostgreSQL: the sampler's COUNT over a text key is cancelled at `tuning.statement_timeout_s` and fails the run by RIVET_SOURCE_STATEMENT_TIMEOUT naming the setting; 0 leaves it unbounded and every row arrives.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_parallel.rs",
            test: "a_percentile_sampler_read_obeys_the_statement_timeout_postgres",
        }),
    };
    ChunkingKeysetParallelSamplerStatementTimeoutMysqlScalarRead => {
        matrix: Chunking,
        id: "keyset_parallel_sampler_statement_timeout__mysql_scalar_read",
        what: "MySQL: the source's bounded scalar read is cancelled at its budget by the coded statement-timeout error, the session serves the next read, and budget 0 lets the read finish.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_parallel.rs",
            test: "a_bounded_scalar_read_is_cancelled_at_its_budget_mysql",
        }),
    };
    ChunkingKeysetParallelSamplerStatementTimeoutOfflineEveryRead => {
        matrix: Chunking,
        id: "keyset_parallel_sampler_statement_timeout__offline_every_read",
        what: "Offline, over a fake source and every dialect of `SqlEngine::ALL`: every read on the percentile, seek and recut paths carries the run's statement timeout, and 0 changes no boundary.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/keyset/boundaries.rs",
            test: "every_sampler_read_runs_under_the_statement_timeout",
        }),
    };
    ChunkingKeysetParallelIncremental => {
        matrix: Chunking,
        id: "keyset_parallel_incremental",
        what: "`chunk_by_key` with `parallel:` and `keyset_incremental`: an unchanged re-run adds no row and the run after an insert adds only the new keys.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_parallel.rs",
            body: "a_parallel_keyset_reads_only_the_new_keys",
            stem: "parallel_keyset_incremental",
        }),
    };
    ChunkingKeysetKeyTypeAdmissionPostgresBytea => {
        matrix: Chunking,
        id: "keyset_key_type_admission__postgres_bytea",
        what: "A PostgreSQL bytea unique key is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run over several pages, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_postgres_bytea_unique_key",
        }),
    };
    ChunkingKeysetKeyTypeAdmissionMysqlBinary16 => {
        matrix: Chunking,
        id: "keyset_key_type_admission__mysql_binary16",
        what: "A MySQL BINARY(16) primary key is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run over several pages, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mysql_binary16_primary_key",
        }),
    };
    ChunkingKeysetKeyTypeAdmissionMssqlVarbinary => {
        matrix: Chunking,
        id: "keyset_key_type_admission__mssql_varbinary",
        what: "A SQL Server varbinary unique key is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run over several pages, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mssql_varbinary_unique_key",
        }),
    };
    ChunkingKeysetKeyTypeAdmissionMysqlTime => {
        matrix: Chunking,
        id: "keyset_key_type_admission__mysql_time",
        what: "A MySQL TIME unique key is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run over several pages, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mysql_time_unique_key",
        }),
    };
    ChunkingKeysetKeyTypeAdmissionMysqlTinyint1 => {
        matrix: Chunking,
        id: "keyset_key_type_admission__mysql_tinyint1",
        what: "A MySQL TINYINT(1) unique key is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run over several pages, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mysql_tinyint1_unique_key",
        }),
    };
    ChunkingKeysetKeyTypeAdmissionMysqlEnum => {
        matrix: Chunking,
        id: "keyset_key_type_admission__mysql_enum",
        what: "A MySQL ENUM unique key is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run over several pages, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mysql_enum_unique_key",
        }),
    };
    ChunkingKeysetKeyTypeAdmissionPostgresTime => {
        matrix: Chunking,
        id: "keyset_key_type_admission__postgres_time",
        what: "A PostgreSQL time unique key is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run over several pages, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_postgres_time_unique_key",
        }),
    };
    ChunkingKeysetKeyTypeAdmissionMssqlTime => {
        matrix: Chunking,
        id: "keyset_key_type_admission__mssql_time",
        what: "A SQL Server time unique key is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run over several pages, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mssql_time_unique_key",
        }),
    };
    ChunkingKeysetKeyTypeReadableTypes => {
        matrix: Chunking,
        id: "keyset_key_type_readable_types",
        what: "Under `chunk_by_key`, every key type in the engine's list of types the cursor reads (integer, text, date and timestamp up to microseconds among them) delivers the seeded ids exactly once over several pages; the neighbour of the keyset_key_type_admission rows that must not change.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_key_type.rs",
            body: "every_cursor_key_type_delivers",
            stem: "keyset_key_types_the_cursor_reads_deliver_the_seeded_ids",
        }),
    };
    ChunkingKeysetKeyTypeReadableTypesMongoStringId => {
        matrix: Chunking,
        id: "keyset_key_type_readable_types__mongo_string_id",
        what: "MongoDB: a string `_id` pages through the typed cursor and the whole collection is delivered once.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo.rs",
            test: "mongo_batch_typed_cursor_pages_string_id",
        }),
    };
    ChunkingKeysetKeyTypeParallelSampler => {
        matrix: Chunking,
        id: "keyset_key_type_parallel_sampler",
        what: "The same `chunk_by_key` key types deliver the seeded ids exactly once under `parallel:`, so each split point is read as a value its own engine reads back; PostgreSQL's list has timestamptz(6), SQL Server's datetimeoffset(6).",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_key_type.rs",
            body: "every_sampler_key_type_delivers",
            stem: "keyset_key_types_the_sampler_reads_deliver_the_seeded_ids_in_parallel",
        }),
    };
    ChunkingKeysetKeyTypeOracleBareNumber => {
        matrix: Chunking,
        id: "keyset_key_type_oracle_bare_number",
        what: "An Oracle NUMBER with no precision keys a sequential keyset seek: integers, fractions across zero, 35 digits and both exponent extremes deliver the seeded ids once.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_bare_number_keyset_key_delivers_the_seeded_ids_once_oracle",
        }),
    };
    ChunkingKeysetKeyTypeOracleBareNumberParallel => {
        matrix: Chunking,
        id: "keyset_key_type_oracle_bare_number__parallel",
        what: "The same bare NUMBER keys deliver the seeded ids once under `parallel:`.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_bare_number_keyset_key_delivers_the_seeded_ids_once_in_parallel_oracle",
        }),
    };
    ChunkingKeysetKeyTypeOracleInexactNumber => {
        matrix: Chunking,
        id: "keyset_key_type_oracle_inexact_number",
        what: "Oracle FLOAT, NUMBER(12,2), NUMBER(*,2), NUMBER(5,-2), NUMBER(38,-5), NUMBER(38,39), BINARY_DOUBLE and TIMESTAMP WITH LOCAL TIME ZONE keys are refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run, with no file written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_binary_double_a_float_a_scaled_number_and_a_local_time_zone_keyset_key_stay_refused_oracle",
        }),
    };
    ChunkingKeysetKeyOracleCatalogFactUnderOverride => {
        matrix: Chunking,
        id: "keyset_key_oracle_catalog_fact_under_override",
        what: "An Oracle TIMESTAMP(9) key stays refused under the timestamp_ns override at check, plan and run, and check says no override lifts it.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_timestamp_9_keyset_key_under_the_timestamp_ns_override_stays_refused_oracle",
        }),
    };
    ChunkingKeysetKeyOracleCatalogFactUnderOverrideNumber => {
        matrix: Chunking,
        id: "keyset_key_oracle_catalog_fact_under_override_number",
        what: "Oracle FLOAT, NUMBER(12,2), NUMBER(*,2) and NUMBER(5,-2) keys stay refused under an int64 and under a string override (the two scaled NUMBERs under int64 by RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_scaled_number_a_float_and_a_negative_scale_keyset_key_stay_refused_under_a_columns_override_oracle",
        }),
    };
    ChunkingKeysetKeyCompositeCatalogFactMssqlDatetime27 => {
        matrix: Chunking,
        id: "keyset_key_composite_catalog_fact__mssql_datetime2_7",
        what: "A SQL Server composite key whose second column is a datetime2(7) declared `timestamp` is refused at check, plan and run.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_datetime2_7_composite_keyset_key_is_refused_mssql",
        }),
    };
    ChunkingKeysetKeyCompositeCatalogFactOracleTimestamp9 => {
        matrix: Chunking,
        id: "keyset_key_composite_catalog_fact__oracle_timestamp_9",
        what: "An Oracle composite key whose second column is a TIMESTAMP(9), with or without the timestamp_ns override, is refused at check, plan and run.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_timestamp_9_composite_keyset_key_is_refused_oracle",
        }),
    };
    ChunkingKeysetKeyCompositeOracleInexactNumber => {
        matrix: Chunking,
        id: "keyset_key_composite_oracle_inexact_number",
        what: "An Oracle composite key whose second column is a FLOAT, or a NUMBER(12,2) under a string override, delivers the seeded ids once; the NUMBER(12,2) under an int64 override is refused by RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_float_and_a_scaled_number_composite_keyset_key_deliver_the_seeded_ids_once_oracle",
        }),
    };
    ChunkingKeysetKeyTypeJsonb => {
        matrix: Chunking,
        id: "keyset_key_type_jsonb",
        what: "A PostgreSQL jsonb keyset key, single and composite, delivers the seeded ids once.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_jsonb_keyset_key_delivers_the_seeded_ids_once_postgres",
        }),
    };
    ChunkingKeysetSubMicrosecondKeyMssqlDatetime27 => {
        matrix: Chunking,
        id: "keyset_sub_microsecond_key__mssql_datetime2_7",
        what: "A SQL Server datetime2(7) key, undeclared or declared `timestamp`, a tick past each microsecond, is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE at check, plan and run, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mssql_datetime2_7_distinct_microseconds",
        }),
    };
    ChunkingKeysetSubMicrosecondKeyMssqlInsideOneMicrosecond => {
        matrix: Chunking,
        id: "keyset_sub_microsecond_key__mssql_inside_one_microsecond",
        what: "The same declared key with every row inside one microsecond is refused.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mssql_datetime2_7_inside_one_microsecond",
        }),
    };
    ChunkingKeysetSubMicrosecondKeyMssqlDatetimeoffset7 => {
        matrix: Chunking,
        id: "keyset_sub_microsecond_key__mssql_datetimeoffset_7",
        what: "A SQL Server datetimeoffset(7) key declared `timestamp_tz` is refused.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mssql_datetimeoffset_7_distinct_microseconds",
        }),
    };
    ChunkingKeysetSubMicrosecondKeyMssqlTimestampNs => {
        matrix: Chunking,
        id: "keyset_sub_microsecond_key__mssql_timestamp_ns",
        what: "A SQL Server datetime2(7) key under the timestamp_ns override delivers the seeded ids once.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_datetime2_7_key_under_the_timestamp_ns_override_delivers_the_seeded_ids_once_mssql",
        }),
    };
    ChunkingKeysetSubMicrosecondKeyOracleTimestamp9 => {
        matrix: Chunking,
        id: "keyset_sub_microsecond_key__oracle_timestamp_9",
        what: "An Oracle TIMESTAMP(9) key is refused at check, plan and run, with no part written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_timestamp_9_keyset_key_stays_refused_oracle",
        }),
    };
    ChunkingKeysetKeyTypeAliasPostgresDomain => {
        matrix: Chunking,
        id: "keyset_key_type_alias__postgres_domain",
        what: "A keyset key declared through a PostgreSQL domain over bytea is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_postgres_domain_over_bytea",
        }),
    };
    ChunkingKeysetKeyTypeAliasMssqlAlias => {
        matrix: Chunking,
        id: "keyset_key_type_alias__mssql_alias",
        what: "A keyset key declared through a SQL Server alias type over datetime2(7), declared `timestamp`, is refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_mssql_alias_type_over_datetime2_7",
        }),
    };
    ChunkingKeysetKeyTypeAliasReadablePostgresDomain => {
        matrix: Chunking,
        id: "keyset_key_type_alias_readable__postgres_domain",
        what: "A PostgreSQL domain over text delivers the seeded ids once over several pages.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "a_domain_over_text_keyset_key_delivers_the_seeded_ids_once_postgres",
        }),
    };
    ChunkingKeysetKeyTypeAliasReadableMssqlAlias => {
        matrix: Chunking,
        id: "keyset_key_type_alias_readable__mssql_alias",
        what: "A SQL Server alias type over datetime2(6) delivers the seeded ids once over several pages.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "an_alias_type_over_datetime2_6_keyset_key_delivers_the_seeded_ids_once_mssql",
        }),
    };
    ChunkingKeysetKeyInitScaffoldPostgres => {
        matrix: Chunking,
        id: "keyset_key_init_scaffold__postgres",
        what: "PostgreSQL `rivet init --mode chunked` writes `chunk_by_key` for a text primary key and none, with the `NOTE: no chunk key` line, for a bytea one; both written configs run.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "init_scaffolds_no_keyset_key_for_a_bytea_primary_key_postgres",
        }),
    };
    ChunkingKeysetKeyInitScaffoldMysql => {
        matrix: Chunking,
        id: "keyset_key_init_scaffold__mysql",
        what: "MySQL `rivet init --mode chunked` writes `chunk_by_key` for a VARCHAR(16) primary key and none for a BINARY(16) one; both written configs run.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "init_scaffolds_no_keyset_key_for_a_binary16_primary_key_mysql",
        }),
    };
    ChunkingKeysetKeyInitScaffoldMssql => {
        matrix: Chunking,
        id: "keyset_key_init_scaffold__mssql",
        what: "SQL Server `rivet init --mode chunked` writes `chunk_by_key` for a primary key of an alias type over datetime2(6) and none for one over datetime2(7), which lands at microseconds; both written configs run.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "init_scaffolds_a_keyset_key_for_an_alias_of_datetime2_6_and_none_for_one_of_datetime2_7_mssql",
        }),
    };
    ChunkingKeysetUnusableKeyOnAOneChunkTablePostgres => {
        matrix: Chunking,
        id: "keyset_unusable_key_on_a_one_chunk_table__postgres",
        what: "Owner decision Q11 (2026-11-03): a PostgreSQL bytea key the cursor cannot advance is refused although the table fits one chunk.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_on_a_one_chunk_table_postgres_bytea_unique_key",
        }),
    };
    ChunkingKeysetUnusableKeyOnAOneChunkTableMysql => {
        matrix: Chunking,
        id: "keyset_unusable_key_on_a_one_chunk_table__mysql",
        what: "A MySQL BINARY(16) key is refused although the table fits one chunk.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_on_a_one_chunk_table_mysql_binary16_primary_key",
        }),
    };
    ChunkingKeysetUnusableKeyOnAOneChunkTableMssql => {
        matrix: Chunking,
        id: "keyset_unusable_key_on_a_one_chunk_table__mssql",
        what: "A SQL Server datetime2(7) key declared `timestamp` is refused although the table fits one chunk.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_keyset_key_type.rs",
            test: "keyset_key_is_refused_on_a_one_chunk_table_mssql_datetime2_7_key",
        }),
    };
    ChunkingKeysetInitGeneratesForPkOffline => {
        matrix: Chunking,
        id: "keyset_init_generates_for_pk__offline",
        what: "Offline, for every engine the seam does not refuse chunked mode: `rivet init` scaffolds `chunk_by_key` with `chunk_checkpoint` for a single-integer-PK table, never `chunk_column`.",
        codes: &[],
        body: Body::External(External {
            file: "src/init/mod.rs",
            test: "generate_config_chunked_single_pk_uses_keyset",
        }),
    };
    ChunkingKeysetInitGeneratesForPkOracleNumber19 => {
        matrix: Chunking,
        id: "keyset_init_generates_for_pk__oracle_number_19",
        what: "Oracle: `rivet init` on a NUMBER(19) key past i64::MAX scaffolds `chunk_by_key`, and the run delivers every row once.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "an_init_generated_config_keysets_a_number_19_key_past_i64",
        }),
    };
    ChunkingKeysetInitAndPlannerAgree => {
        matrix: Chunking,
        id: "keyset_init_and_planner_agree",
        what: "Offline, for every engine of `SqlEngine::ALL` and every type: `rivet init` marks a column not usable as a keyset key exactly when the planner refuses it.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source/src/source/init/table.rs",
            test: "init_and_the_planner_refuse_the_same_keyset_keys",
        }),
    };
    ChunkingRangeAutoSingleIntPkPostgresPlanApply => {
        matrix: Chunking,
        id: "range_auto_single_int_pk__postgres_plan_apply",
        what: "PostgreSQL: `plan` precomputes 3 chunk ranges for `chunk_column: id` and `apply` writes every source id.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_plan_apply.rs",
            test: "plan_and_apply_chunked_export_round_trip_uses_precomputed_ranges",
        }),
    };
    ChunkingRangeAutoSingleIntPk => {
        matrix: Chunking,
        id: "range_auto_single_int_pk",
        what: "`mode: chunked` over a `table:` with no `chunk_column` range-chunks on the single integer primary key: 4 files for 2000 rows at 500 a chunk, every row once.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_catalog_hints.rs",
            body: "chunked_resolves_the_chunk_column_from_the_primary_key",
            stem: "range_auto_single_int_pk",
        }),
    };
    ChunkingRangeAutoSingleIntPkMongoParallelId => {
        matrix: Chunking,
        id: "range_auto_single_int_pk__mongo_parallel_id",
        what: "MongoDB: `parallel: 4` over an integer `_id` delivers the whole collection.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo.rs",
            test: "mongo_batch_parallel_integer_id_no_loss_or_dup",
        }),
    };
    ChunkingRangeChunkSizeMemoryMb => {
        matrix: Chunking,
        id: "range_chunk_size_memory_mb",
        what: "`chunk_size_memory_mb`, with `chunk_column` named and resolved from the key, derives a chunk size below the table: every row once, in at least two parts.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_catalog_hints.rs",
            body: "memory_budget_derives_a_chunk_size_below_the_table",
            stem: "range_chunk_size_memory_mb",
        }),
    };
    ChunkingRangeSparseGappyKeyPostgresRowCountMin => {
        matrix: Chunking,
        id: "range_sparse_gappy_key__postgres_row_count_min",
        what: "PostgreSQL: range windows with no rows do not fail a `row_count_min` the export's total meets.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/gremlin.rs",
            test: "gremlin_chunked_empty_middle_chunk_does_not_false_fire_row_count_min",
        }),
    };
    ChunkingRangeSparseGappyKey => {
        matrix: Chunking,
        id: "range_sparse_gappy_key",
        what: "Range chunking over a key with a wide hole (ids 1..=50 and 1001..=1050): the empty middle windows lose no row and the run completes.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "range_over_a_gappy_key_loses_no_row",
            stem: "range_sparse_gappy_key",
        }),
    };
    ChunkingRangeCrashResumeCheckpoint => {
        matrix: Chunking,
        also: &[Matrix::Resilience],
        id: "range_crash_resume_checkpoint",
        what: "`chunk_checkpoint`, a crash after a chunk's file is recorded and before its task commits, then `--resume`: the chunk runs again (at-least-once), the manifest declares the surplus and every id survives, on both state backends.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_chunked_recovery.rs",
            body: "range_checkpoint_resume_after_a_crash_before_commit",
            stem: "range_crash_resume_checkpoint",
        }),
    };
    ChunkingRangeCrashResumeCheckpointOracleEveryHook => {
        matrix: Chunking,
        also: &[Matrix::Resilience],
        id: "range_crash_resume_checkpoint__oracle_every_hook",
        what: "Oracle: every range-chunked runner (plain and checkpointed, sequential and parallel) faulted at its hooks and recovered loses no row, and a transient chunk write is retried.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "every_chunked_range_runner_hook_loses_nothing_on_oracle",
        }),
    };
    ChunkingChunkCountN => {
        matrix: Chunking,
        also: &[Matrix::CliFlag],
        id: "chunk_count_n",
        what: "`chunk_count: N` over a dense key writes exactly N parts and every row once (DuckDB).",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "run_chunk_count",
            stem: "stand_chunk_count",
        }),
    };
    ChunkingChunkByDays => {
        matrix: Chunking,
        also: &[Matrix::CliFlag],
        id: "chunk_by_days",
        what: "`chunk_by_days: 7` on a DATE column over a 35-day span writes 5 parts and every row once (DuckDB).",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "run_chunk_by_days",
            stem: "stand_chunk_by_days",
        }),
    };
    ChunkingChunkByDaysOracleRegionNamedTstz => {
        matrix: Chunking,
        id: "chunk_by_days__oracle_region_named_tstz",
        what: "Oracle: `chunk_by_days` over a region-named TIMESTAMP WITH TIME ZONE delivers every row once.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "chunk_by_days_over_a_region_named_tstz_reads_every_row",
        }),
    };
    ChunkingChunkByDaysEmptyTable => {
        matrix: Chunking,
        id: "chunk_by_days_empty_table",
        what: "`chunk_by_days` over an empty table exits 0 and leaves the same files, `_SUCCESS`, manifest rows and journal as the empty table range-chunked on its id.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "run_empty_table_under_chunk_by_days",
            stem: "stand_empty_table_under_chunk_by_days",
        }),
    };
    ChunkingSnapshotFull => {
        matrix: Chunking,
        also: &[Matrix::CrossConfig, Matrix::Resilience],
        id: "snapshot_full",
        what: "`mode: full` run twice into one prefix: the second run adds its own files beside the first's, both hold every key and the manifest copies sum both runs.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Full)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_resume.rs",
            body: "full_runs_accumulate_in_one_prefix",
            stem: "snapshot_full",
        }),
    };
    ChunkingSnapshotFullOracleEverySeededTable => {
        matrix: Chunking,
        id: "snapshot_full__oracle_every_seeded_table",
        what: "Oracle: every seeded table but the two widest exports with the Parquet row count equal to its COUNT(*); a repeated run is not graded.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "every_seeded_oracle_table_exports_every_row",
        }),
    };
    ChunkingSnapshotFullOracleWideSeededTables => {
        matrix: Chunking,
        id: "snapshot_full__oracle_wide_seeded_tables",
        what: "Oracle: the two widest seeded tables export with the Parquet row count equal to its COUNT(*); a repeated run is not graded.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "every_wide_seeded_oracle_table_exports_every_row",
        }),
    };
    ChunkingIncrementalCursor => {
        matrix: Chunking,
        id: "incremental_cursor",
        what: "`mode: incremental` on a timestamp cursor: an unchanged second run adds nothing and the run after an insert delivers exactly the new rows in one more file.",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_resume.rs",
            body: "incremental_third_run_delivers_only_the_new_rows",
            stem: "incremental_cursor",
        }),
    };
    ChunkingGuardSparseBailWarn => {
        matrix: Chunking,
        also: &[Matrix::CliFlag],
        id: "guard_sparse_bail_warn",
        what: "A range plan over a sparse key, which would run thousands of near-empty windows: PostgreSQL, SQL Server and Oracle prove it from a scan-free estimate and refuse; MySQL, with no trustworthy estimate, warns and runs.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "run_sparse_guard",
            stem: "stand_sparse_guard",
        }),
    };
    ChunkingGuardNullKeyedRangeBail => {
        matrix: Chunking,
        also: &[Matrix::CliFlag],
        id: "guard_null_keyed_range_bail",
        what: "A range export over a chunk column that holds NULLs is refused: BETWEEN would drop those rows.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "run_null_keyed_bail",
            stem: "stand_null_keyed_bail",
        }),
    };
    ChunkingGuardKeysetNonUsableKeyBail => {
        matrix: Chunking,
        id: "guard_keyset_non_usable_key_bail",
        what: "`chunk_by_key` on a NOT NULL column with no unique index is refused as no usable keyset key.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "keyset_key_with_no_unique_index_bails",
            stem: "guard_keyset_non_usable_key_bail",
        }),
    };
    ChunkingGuardKeysetNonUsableKeyBailMssqlNullableUnique => {
        matrix: Chunking,
        id: "guard_keyset_non_usable_key_bail__mssql_nullable_unique",
        what: "SQL Server: `chunk_by_key` on a nullable UNIQUE column is refused, the refusal naming NOT NULL.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mssql_chunked.rs",
            test: "roast_mssql_chunk_by_key_on_a_nullable_unique_key_bails_loud",
        }),
    };
    ChunkingGuardKeysetNonUsableKeyBailMongoHeterogeneousId => {
        matrix: Chunking,
        id: "guard_keyset_non_usable_key_bail__mongo_heterogeneous_id",
        what: "MongoDB: paging over an `_id` of two BSON types is refused naming the cause, and the full scan of the same collection reads every `_id`.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo.rs",
            test: "mongo_keyset_on_heterogeneous_id_errors_loudly_full_scan_still_works",
        }),
    };
    ChunkingKeysetUnsignedKeyCompleteness => {
        matrix: Chunking,
        also: &[Matrix::CliFlag],
        id: "keyset_unsigned_key_completeness",
        what: "MySQL: a multi-page keyset over a BIGINT UNSIGNED key with ids past i64::MAX delivers every row (field bug, 0.21.2).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/chunking_stand.rs",
            test: "stand_keyset_unsigned_key_completeness_mysql",
        }),
    };
    ChunkingKeysetUnsignedKeyCompletenessCursorExtraction => {
        matrix: Chunking,
        id: "keyset_unsigned_key_completeness__cursor_extraction",
        what: "Offline: the cursor read-back takes a UInt64 value near u64::MAX from a batch.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/sink/cursor.rs",
            test: "cursor_unsigned_integers_field_bug",
        }),
    };
    ChunkingGuardSmallTableSnapshotEscape => {
        matrix: Chunking,
        id: "guard_small_table_snapshot_escape",
        what: "PostgreSQL: `plan` keeps a small table chunked when `chunk_checkpoint: true` is explicit, instead of downgrading it to one snapshot pass.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/roast_small_table_escape.rs",
            test: "roast_small_table_escape_respects_explicit_chunk_checkpoint",
        }),
    };
    ChunkingGuardStaleLowEstimateKeepsChunked => {
        matrix: Chunking,
        id: "guard_stale_low_estimate_keeps_chunked",
        what: "`mode: chunked` over a table larger than chunk_size whose catalog estimate is stale and small: `check` names range chunking and `run` writes one part per chunk.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_stale_low_estimate_does_not_run_chunked_as_one_pass",
            stem: "a_stale_low_estimate_does_not_run_chunked_as_one_pass",
        }),
    };
    ChunkingRangeQueryAliasesChunkColumn => {
        matrix: Chunking,
        id: "range_query_aliases_chunk_column",
        what: "`query:` renames another column to the chunk column's name: the windows come from the query's own output and its rows are delivered.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_planner_zero_rows.rs",
            body: "a_query_that_aliases_the_chunk_column_delivers_its_rows",
            stem: "a_query_that_aliases_the_chunk_column_delivers_its_rows",
        }),
    };
    ChunkingRangeQueryNonAsciiText => {
        matrix: Chunking,
        id: "range_query_non_ascii_text",
        what: "A chunked `query:` holding non-ASCII text before its outer FROM delivers the rows and the literal of the same query spelled in ASCII.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_non_ascii_query.rs",
            body: "a_chunked_query_holding_non_ascii_text_delivers_its_rows",
            stem: "a_chunked_query_holding_non_ascii_text_delivers_its_rows",
        }),
    };
    ChunkingBareTableNameInTheLoginsSchema => {
        matrix: Chunking,
        id: "bare_table_name_in_the_logins_schema",
        what: "A `table:` without a schema is planned as the login's own SELECT finds it, though the stand's schema holds a keyed table of the same name: a repeated chunk key is refused (RIVET_PLAN_CHUNK_KEY_UNUSABLE), a nullable cursor too (RIVET_PLAN_CURSOR_NULLABLE), decimals keep their scale, and a table that only the login's schema holds is chunked. On MySQL, where the URL names the schema: a URL without a database exports a qualified table in chunks and refuses a bare one (RIVET_CONFIG_SOURCE_URL_INVALID).",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_bare_table_name.rs", body: "a_bare_table_name_is_planned_as_the_login_reads_it", stem: "a_bare_table_name_is_planned_as_the_login_reads_it" }),
    };
    ChunkingKeysetParallelIncrementalNarrowIntKey => {
        matrix: Chunking,
        id: "keyset_parallel_incremental_narrow_int_key",
        what: "Parallel `keyset_incremental` on a narrow integer key (SMALLINT; NUMBER(5) on Oracle): run 1 delivers every row, run 2 only the keys added since, each once.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_planner_zero_rows.rs",
            body: "a_narrow_int_key_delivers_the_source_rows",
            stem: "parallel_keyset_incremental_on_a_narrow_int_key_delivers_the_source_rows",
        }),
    };
    ChunkingGuardProbeValueOfUnreadableType => {
        matrix: Chunking,
        id: "guard_probe_value_of_unreadable_type",
        what: "PostgreSQL: a range probe whose non-NULL value the adapter cannot read is refused naming the type; over an empty table the same config is an empty success.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_planner_zero_rows.rs",
            test: "a_probe_value_of_an_unreadable_type_is_refused_by_name_postgres",
        }),
    };
    CdcInitialSnapshotThenStream => {
        matrix: Cdc,
        id: "cdc_initial_snapshot_then_stream",
        what: "`initial: snapshot`: the first run's snapshot holds the pre-existing rows. PostgreSQL, MySQL, SQL Server and Oracle also assert that the next run delivers the later insert alone; the MongoDB body asserts the snapshot only (500 documents).",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "the_rows_before_the_stream_come_first",
            stem: "cdc_initial_snapshot_covers_preexisting_rows",
        }),
    };
    CdcResumeOnlyNewChanges => {
        matrix: Cdc,
        id: "cdc_resume_only_new_changes",
        what: "new rows are delivered, and a second run from the stored position (PostgreSQL slot, MySQL binlog checkpoint, SQL Server from-LSN, MongoDB resume token, Oracle SCN checkpoint) delivers only the changes made since the first. PostgreSQL, MySQL, SQL Server and Oracle assert the ids and ops of the second run (`insert`; Oracle an `update` beside it); for MongoDB the two runs are the ones after an anchor run, and MongoDB asserts the first of them delivers every new document and the second none.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "a_resumed_stream_delivers_only_the_new_changes",
            stem: "cdc_resume_captures_only_new_changes",
        }),
    };
    CdcInsertCapturePostgres => {
        matrix: Cdc,
        id: "cdc_insert_capture_postgres",
        what: "PostgreSQL change stream, read directly: an INSERT, an UPDATE and a DELETE of one row decode as those three ops in commit order.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source-pg/src/source/postgres/cdc.rs",
            test: "streams_insert_update_delete",
        }),
    };
    CdcInsertCaptureMysql => {
        matrix: Cdc,
        id: "cdc_insert_capture_mysql",
        what: "MySQL change stream, read directly: an INSERT, an UPDATE and a DELETE decode as those three ops with typed after and before images and a binlog position.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source-mysql/src/mysql/cdc.rs",
            test: "streams_typed_insert_update_delete",
        }),
    };
    CdcInsertCaptureMssql => {
        matrix: Cdc,
        id: "cdc_insert_capture_mssql",
        what: "SQL Server change stream, read directly: the change table yields an INSERT, an update after-image and a DELETE as those three ops.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source-mssql/src/mssql/cdc.rs",
            test: "streams_change_operations",
        }),
    };
    CdcUpdateAndDeleteCapture => {
        matrix: Cdc,
        id: "cdc_update_and_delete_capture",
        what: "an UPDATE and a DELETE each arrive as a change: the update carries the row as it now is and the delete names the removed row's key. PostgreSQL, MySQL and SQL Server compare the update column by column with a batch export of the row; Oracle asserts the columns the UPDATE did not touch and the whole deleted row; MongoDB asserts the post-image document and the `_id`. SQL Server also grades a legacy LOB delete as refused and the deleted values of the MAX types.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "an_update_and_a_delete_carry_the_row",
            stem: "cdc_update_and_delete_carry_the_row",
        }),
    };
    CdcResumeIdleFirstRun => {
        matrix: Cdc,
        id: "cdc_resume_idle_first_run",
        what: "a first run that captures nothing still pins the position: a change made after it is captured by the next run, never skipped to the current position.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "an_idle_first_run_keeps_its_position",
            stem: "cdc_idle_first_run_then_change_is_captured",
        }),
    };
    CdcLogGoneBeforeFirstChangesRun => {
        matrix: Cdc,
        also: &[Matrix::FailLoud],
        id: "cdc_log_gone_before_first_changes_run",
        what: "the position the stream must resume from is gone before the first changes run (PostgreSQL slot dropped under a baseline; SQL Server change rows cleaned up; MongoDB oplog rolled past the resume token; MySQL a checkpoint naming a binlog file the server does not hold; Oracle a checkpoint set below the retained redo): the run fails instead of re-anchoring. All but MySQL also follow the printed re-baseline remedy and assert what the re-read baseline holds (SQL Server and MongoDB refuse twice first); MySQL asserts the failure and that no `_SUCCESS` is written. MySQL and Oracle forge the position instead of purging the server's log.",
        codes: &[],
        needs: CDC,
        stands: &[
            (SourceType::Mongo, "live+gate-only: docker (a throwaway mongo replica set, `mongosh` in the image)"),
        ],
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "a_log_gone_before_it_is_read_is_refused",
            stem: "cdc_log_gone_before_the_first_changes_run_is_refused",
        }),
    };
    CdcCrashAtLeastOnce => {
        matrix: Cdc,
        id: "cdc_crash_at_least_once",
        what: "a crash after a part is flushed and before the checkpoint or ack (`cdc_after_flush_before_ack`) does not advance the resume position: the next run delivers the un-acked changes again, none lost.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "a_crash_before_the_ack_is_read_again",
            stem: "cdc_crash_before_the_ack_is_reread_on_resume",
        }),
    };
    CdcLeaseLost => {
        matrix: Cdc,
        id: "cdc_lease_lost",
        what: "a run stalled past its export lease with a part written and not declared, while another run delivered its changes, stops with the lost lease: no manifest, no file of its own, no move of the position, and the next run adds nothing.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "a_stream_that_lost_its_lease_stops",
            stem: "cdc_that_lost_its_lease_stops",
        }),
    };
    CdcLeaseNobodyTook => {
        matrix: Cdc,
        id: "cdc_lease_nobody_took",
        what: "a run stalled past its export lease with a part written and not declared, while no other run took the lease, takes it again and delivers every change once.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "a_stream_whose_lease_nobody_took_goes_on",
            stem: "cdc_whose_lease_nobody_took_goes_on",
        }),
    };
    CdcSchemaDrift => {
        matrix: Cdc,
        id: "cdc_schema_drift",
        what: "a column added to a captured table after the stream began is delivered with its value: PostgreSQL, MySQL and Oracle on the next run, SQL Server through a new capture instance; MongoDB has no column, and a field added while the run is open is in the `document` column.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "a_column_added_between_runs_is_delivered",
            stem: "cdc_delivers_a_column_added_to_the_source",
        }),
    };
    CdcStopAfterColumnRollPostgres => {
        matrix: Cdc,
        id: "cdc_stop_after_column_roll_postgres",
        what: "PostgreSQL: a run stopped right after the roll a column added while it is open forces resumes at the commit before the change that caused it, so the next run delivers that change.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_schema_drift.rs",
            test: "pg_cdc_a_stop_after_the_column_added_roll_resumes_at_the_row_that_carried_it",
        }),
    };
    CdcStopAfterColumnRollMysql => {
        matrix: Cdc,
        id: "cdc_stop_after_column_roll_mysql",
        what: "MySQL: a run stopped right after the roll a column added while it is open forces resumes at the commit before the change that caused it, so the next run delivers that change.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_schema_drift.rs",
            test: "mysql_cdc_a_stop_after_the_column_added_roll_resumes_at_the_row_that_carried_it",
        }),
    };
    CdcColumnRetypedWhileARunIsOpen => {
        matrix: Cdc,
        id: "cdc_column_retyped_while_a_run_is_open",
        what: "an integer column retyped to text while a run is open: a value written after it lands as written ('007', not 7), in a new part under the new type, on PostgreSQL, MySQL and SQL Server; Oracle refuses an open run (`until_current: false`), and MongoDB carries the value in the `document` column.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cdc_schema_drift.rs",
            body: "a_column_retyped_while_a_run_is_open_lands_as_written",
            stem: "a_column_retyped_while_a_run_is_open_lands_as_written",
        }),
    };
    CdcValueWrittenBeforeATypeChange => {
        matrix: Cdc,
        id: "cdc_value_written_before_a_type_change",
        what: "a value written under one column type and read after the column was retyped is the value the server converts it to, not its log form read by the new type: PostgreSQL over both slot kinds, SQL Server and MySQL; one the new type cannot hold is refused until the column is altered back; Oracle refuses a change older than the DDL, and MongoDB carries the value in the `document` column.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cdc_schema_drift.rs",
            body: "a_value_written_before_a_type_change_lands_as_written",
            stem: "a_value_written_before_a_type_change_lands_as_written",
        }),
    };
    CdcAddedColumnTheServerFills => {
        matrix: Cdc,
        also: &[Matrix::Sabotage, Matrix::FailLoud],
        id: "cdc_added_column_the_server_fills",
        what: "a column added with a default: the rows not changed since hold a value the log never carried. On PostgreSQL (both slot kinds), MySQL and Oracle the run takes that value from the source's catalog, a run open at the time too (Oracle has none), and the ClickHouse table holds it in every earlier row, while a NULL written later stays NULL. Where each row has a value of its own (`random()`, a generated column) `run`, `check` and `doctor` stop with RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED, two cycles in a row, until the stream is re-baselined or `rivet state accept` keeps NULL in those rows; a nullable column without a default stops nothing. On PostgreSQL a renamed column holds its values in those rows too, between runs and under an open one, and a column dropped and added again under its name, or rewritten by ALTER TYPE ... USING under one type, stops the same three commands; MySQL and Oracle go on after these without a word. SQL Server stops with RIVET_SOURCE_CDC_PREREQUISITE, as for every added column, one under the name of a dropped column included, and MongoDB logs each document it fills.",
        codes: &[codes::SOURCE_CDC_COLUMN_NOT_LOGGED],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cdc_schema_drift.rs",
            body: "an_added_column_the_server_fills_reaches_the_earlier_rows",
            stem: "an_added_column_the_server_fills_reaches_the_earlier_rows",
        }),
    };
    CdcNeighbourOfARetypedColumn => {
        matrix: Cdc,
        id: "cdc_neighbour_of_a_retyped_column",
        what: "a column nobody altered stops no stream when another column is retyped and the rows are written anew: PostgreSQL over both slot kinds, where the server writes the definition of its neighbours anew too, and after a VACUUM FULL; MySQL, SQL Server and Oracle; MongoDB carries the value in the `document` column.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cdc_schema_drift.rs",
            body: "a_neighbour_of_a_retyped_column_reads_on",
            stem: "a_neighbour_of_a_retyped_column_reads_on",
        }),
    };
    CdcColumnAddedWhileARunIsOpenMssql => {
        matrix: Cdc,
        id: "cdc_column_added_while_a_run_is_open_mssql",
        what: "SQL Server: a capture instance never carries a column added after it was created, so a run open over one stops with RIVET_SOURCE_CDC_PREREQUISITE (exit 1) instead of rolling; the printed remedy delivers every value of the column.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_schema_drift.rs",
            test: "mssql_cdc_a_column_added_while_a_run_is_open_stops_by_code",
        }),
    };
    CdcColumnAddedBeforeAnUnreadChangeIsMinedOracle => {
        matrix: Cdc,
        id: "cdc_column_added_before_an_unread_change_is_mined_oracle",
        what: "Oracle: a change written before an ADD COLUMN and mined after it is refused with RIVET_SOURCE_CDC_UNDECODABLE, nothing delivered and the checkpoint unmoved.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_a_change_older_than_an_alter_is_refused_by_code",
        }),
    };
    CdcWholeDbMultiplexPostgres => {
        matrix: Cdc,
        id: "cdc_whole_db_multiplex_postgres",
        what: "PostgreSQL: one export over two tables rides one slot, routes each table's changes to its own prefix, and a further run re-reads neither.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "pg_cdc_multi_table_stream_uses_one_slot_and_resumes",
        }),
    };
    CdcWholeDbMultiplexMysql => {
        matrix: Cdc,
        id: "cdc_whole_db_multiplex_mysql",
        what: "MySQL: one export over two tables shares one binlog checkpoint, routes each table's changes to its own prefix, and a further run re-reads neither.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "cdc_multi_table_stream_one_binlog_connection_and_resumes",
        }),
    };
    CdcWholeDbMultiplexOracle => {
        matrix: Cdc,
        id: "cdc_whole_db_multiplex_oracle",
        what: "Oracle: two tables in one export share one mining window and one checkpoint; one transaction over both lands in each table's prefix and a further run delivers only the later change.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_two_tables_share_one_window_and_resume",
        }),
    };
    CdcUncapturedCollectionInAMixedTransactionMongo => {
        matrix: Cdc,
        id: "cdc_uncaptured_collection_in_a_mixed_transaction_mongo",
        what: "MongoDB: a transaction over a captured and an uncaptured collection delivers the captured change and none of the other. No body grades one MongoDB stream over several captured collections resuming: that half of the multi-table property is not covered here.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mongo.rs",
            test: "mongo_cdc_mixed_transaction_ending_on_uncaptured_table",
        }),
    };
    CdcSeqTotalOrder => {
        matrix: Cdc,
        id: "cdc_seq_total_order",
        what: "the changes of one source transaction are ordered, so a current-state dedup over them keeps the last write: PostgreSQL, MySQL, SQL Server and Oracle assert that N updates of one key share one `__pos` with `__seq` 0..N-1 and the greatest holds the committed value; MongoDB asserts that a log with two-write transactions, deduped by (`__pos`, `__seq`), equals the source.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "the_changes_of_one_transaction_keep_their_order",
            stem: "cdc_orders_the_changes_of_one_transaction",
        }),
    };
    CdcUntilCurrentBoundedPostgres => {
        matrix: Cdc,
        id: "cdc_until_current_bounded_postgres",
        what: "PostgreSQL: an `until_current` run ends within 30 s while a writer keeps inserting, and delivers the whole backlog written before it.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "pg_cdc_until_current_terminates_under_sustained_writes",
        }),
    };
    CdcUntilCurrentBoundedMysql => {
        matrix: Cdc,
        id: "cdc_until_current_bounded_mysql",
        what: "MySQL: an `until_current` run ends while a writer keeps inserting, and delivers the whole backlog written before it.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "cdc_until_current_terminates_under_sustained_writes",
        }),
    };
    CdcUntilCurrentBoundedMssql => {
        matrix: Cdc,
        id: "cdc_until_current_bounded_mssql",
        what: "SQL Server: an `until_current` run ends within 30 s while a writer keeps inserting, and delivers the whole backlog written before it.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_cdc_until_current_terminates_under_sustained_writes",
        }),
    };
    CdcUntilCurrentBoundedMongo => {
        matrix: Cdc,
        id: "cdc_until_current_bounded_mongo",
        what: "MongoDB: an `until_current` run ends within 6 s while a writer keeps upserting, and delivers the whole backlog written before it.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mongo.rs",
            test: "roast_until_current_terminates_under_sustained_writes_and_keeps_backlog",
        }),
    };
    CdcShardedMongoRunDeliversEveryWriteCommittedBeforeItStarted => {
        matrix: Cdc,
        id: "cdc_sharded_mongo_run_delivers_every_write_committed_before_it_started",
        what: "MongoDB sharded source (mongos merges two shards' change streams): after each of four rounds of writes a run is made, and the loaded ClickHouse state equals the source, so a run delivers every write committed before it started. The nightly mongo-versions job runs it on 4.4 and 5.0 too, where the stream opens without pre-images; the request rule is pinned by the_pre_image_request_follows_the_server_version. Chunks moving and runs killed are a_sharded_mongo_stream_with_chunks_moving_and_runs_killed_loads_into_clickhouse_as_the_source.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_sharded_mongo_run_delivers_every_write_committed_before_it_started",
        }),
    };
    CdcUntilCurrentOpenBoundTwoRuns => {
        matrix: Cdc,
        id: "cdc_until_current_open_bound_two_runs",
        what: "with a writer committing during run 1, an `until_current` run ends; run 2 drains the rest, and the two runs together hold every id the source holds: the tail is deferred to run 2, never dropped. SQL Server compares the count, sum, minimum and maximum of the ids, not each id. Oracle also asserts that run 1 delivers the backlog, so it has no cdc_until_current_bounded row.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "a_bounded_run_ends_while_rows_keep_coming",
            stem: "cdc_until_current_open_bound_two_runs_lose_nothing",
        }),
    };
    CdcNdjsonBounded => {
        matrix: Cdc,
        id: "cdc_ndjson_bounded",
        what: "the NDJSON driver (`rivet cdc` without `--output`) under a live writer ends and writes the whole backlog committed before it to stdout (ADR-0023: stdout is not durable). One engine-independent driver loop, graded on PostgreSQL; Oracle's NDJSON path runs in oracle_cdc_cli_resolves_the_source_from_env_and_file_alike.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_pg_cdc_ndjson_until_current_terminates_and_emits_backlog",
        }),
    };
    CdcEmptyTransactionChurn => {
        matrix: Cdc,
        id: "cdc_empty_transaction_churn",
        what: "PostgreSQL slot retention: row-less transactions (DDL churn) do not pin the slot, a run that captures nothing advances `confirmed_flush_lsn` past them.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_pg_cdc_empty_transaction_churn_must_not_pin_the_slot",
        }),
    };
    CdcBoundedReachesOpenBoundPastForeignSpan => {
        matrix: Cdc,
        id: "cdc_bounded_reaches_open_bound_past_foreign_span",
        what: "PostgreSQL slot peek: one bounded run captures every row of its table although a larger transaction on an uncaptured table sits ahead of them. The Oracle uncaptured-table leg is oracle_cdc_mixed_transaction_ending_on_uncaptured_table.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_pg_cdc_reaches_open_bound_past_a_large_uncaptured_transaction",
        }),
    };
    CdcLargeTransactionAtomicAcrossCrashPostgres => {
        matrix: Cdc,
        id: "cdc_large_transaction_atomic_across_crash_postgres",
        what: "PostgreSQL: a transaction of 12 rows, larger than `rollover: 5`, is crashed at `cdc_after_ack`; after the next run every row of it is delivered.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_pg_cdc_large_transaction_is_atomic_across_a_mid_flush_crash",
        }),
    };
    CdcLargeTransactionAtomicAcrossCrashMysql => {
        matrix: Cdc,
        id: "cdc_large_transaction_atomic_across_crash_mysql",
        what: "MySQL: a transaction of 12 rows, larger than `rollover: 5`, is crashed at `cdc_after_ack`; after the next run every row of it is delivered.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_mysql_cdc_large_transaction_is_atomic_across_a_mid_flush_crash",
        }),
    };
    CdcLargeTransactionAtomicAcrossCrashMssql => {
        matrix: Cdc,
        id: "cdc_large_transaction_atomic_across_crash_mssql",
        what: "SQL Server: a transaction of 12 rows, larger than `rollover: 5`, is crashed at `cdc_after_checkpoint_before_ack`; after the next run every row of it is delivered.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "roast_mssql_cdc_large_transaction_is_atomic_across_a_mid_flush_crash",
        }),
    };
    CdcLargeTransactionAtomicAcrossCrashOracle => {
        matrix: Cdc,
        id: "cdc_large_transaction_atomic_across_crash_oracle",
        what: "Oracle: a transaction of 12 rows, larger than `rollover: 5`, is crashed at `cdc_after_ack`; the crashed and the next run together hold every row of it.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "roast_oracle_cdc_large_transaction_is_atomic_across_a_mid_flush_crash",
        }),
    };
    CdcLargeTransactionAtomicAcrossCrashMongo => {
        matrix: Cdc,
        id: "cdc_large_transaction_atomic_across_crash_mongo",
        what: "MongoDB: a transaction of 12 documents, larger than `rollover: 5`, is crashed at `cdc_after_checkpoint_before_ack` with its first part delivered; after the next run every document of it is delivered.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mongo.rs",
            test: "roast_mongo_cdc_large_transaction_is_atomic_across_a_mid_flush_crash",
        }),
    };
    CdcTypeFidelity => {
        matrix: Cdc,
        also: &[Matrix::CdcTypeFidelity],
        id: "cdc_type_fidelity",
        what: "values delivered through CDC are the values the batch export delivers: PostgreSQL, MySQL, SQL Server and Oracle compare every ledger row of both; MongoDB asserts that the change stream's `document` renders a large Int64, a Decimal128 and nested non-ASCII JSON verbatim, the literals the batch export pins (mongo_batch_type_fidelity_document_is_verbatim_extjson).",
        codes: &[],
        needs: CDC,
        oracle: "independent",
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_type_parity.rs",
            body: "a_change_delivers_the_values_of_a_batch",
            stem: "cdc_delivers_values_as_batch_does",
        }),
    };
    CdcSilentUpdateCaptured => {
        matrix: Cdc,
        id: "cdc_silent_update_captured",
        what: "PostgreSQL: an update that does not bump `updated_at` (the change an incremental `WHERE updated_at > last_seen` sync misses) is captured with its new after-image. The after-image of an update on the other engines is row `cdc_update_and_delete_capture`.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_pg_cdc_captures_a_silent_update_a_watermark_sync_would_miss",
        }),
    };
    CdcPrimaryKeyChangePostgres => {
        matrix: Cdc,
        id: "cdc_primary_key_change_postgres",
        what: "PostgreSQL: an UPDATE that moves the key is a delete of the old key then an insert of the new row, at one `__pos` with the insert's `__seq` after the delete's (ADR-0030); the key is not the leading column. The load cycles a_postgres_cdc_stream_loads_into_clickhouse_and_the_view_matches_the_source and a_key_move_leaves_one_live_row_per_key_in_a_partitioned_base_postgres grade the merged table; an old image that does not carry every key column never splits (pg_cdc_an_update_of_a_replica_identity_index_that_is_not_the_key_stays_one_update, pg_cdc_a_declared_key_absent_from_the_old_key_does_not_split); a table whose changes carry no old image is warned about at open (pg_cdc_warns_about_a_table_whose_changes_carry_no_old_image).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mbt.rs",
            test: "pg_cdc_pk_changing_update_captures_and_does_not_brick",
        }),
    };
    CdcPrimaryKeyChangeMysql => {
        matrix: Cdc,
        id: "cdc_primary_key_change_mysql",
        what: "MySQL: a move of a composite key read from the catalog is a delete then an insert at one `__pos`, and a value change beside it stays an update. The load cycles a_mysql_cdc_stream_loads_into_clickhouse_and_the_view_matches_the_source and a_key_move_leaves_one_live_row_per_key_in_a_partitioned_base_mysql grade the merged table.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mbt.rs",
            test: "mysql_cdc_a_composite_key_move_is_a_delete_then_an_insert",
        }),
    };
    CdcPrimaryKeyChangeMssql => {
        matrix: Cdc,
        id: "cdc_primary_key_change_mssql",
        what: "SQL Server: the change table records a key update as a delete and an insert; the ClickHouse cycle flags the old key deleted and the view matches the source.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_sql_server_cdc_stream_loads_into_clickhouse_and_the_view_matches_the_source",
        }),
    };
    CdcPrimaryKeyChangeOracle => {
        matrix: Cdc,
        id: "cdc_primary_key_change_oracle",
        what: "Oracle: a key update is a delete of the old key then an insert at one position, and one statement that renumbers keys (`id = id + 1`) loses no row. Rows that differ only in the key are told apart by the LogMiner ROWID (oracle_cdc_a_renumber_over_rows_with_equal_images_keeps_every_row); an index-organized or row-movement table has no stable ROWID and keeps the image rule (ADR-0030; a_renumber_over_equal_images_without_a_row_id_documents_the_lost_row); a row wider than 255 columns keeps its ROWID (oracle_cdc_a_key_move_of_a_row_wider_than_255_columns_is_captured_not_refused).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_a_primary_key_update_is_a_delete_then_an_insert",
        }),
    };
    CdcBoundedOnStandbyFailsLoud => {
        matrix: Cdc,
        id: "cdc_bounded_on_standby_fails_loud",
        what: "PostgreSQL standby (in recovery): a bounded `until_current` run fails naming the standby and the escape (`until_current: false`), before creating a slot. Needs the opt-in cdc-standby profile (python3 -m dev.pytools.cdc_stand standby).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_pg_cdc_bounded_on_a_standby_fails_loud",
        }),
    };
    CdcBoundedOnStandbyOracle => {
        matrix: Cdc,
        id: "cdc_bounded_on_standby_oracle",
        what: "Oracle Data Guard standby: a bounded `until_current` run pointed at the standby.",
        codes: &[],
        body: Body::Open("cannot run on this stand, it needs an Oracle Data Guard standby, an Enterprise Edition feature the stand's Oracle Database Free image does not include (a licence, not a harness leg; measured 2026-10-08 on the stand: v$option reports `Oracle Data Guard = FALSE` and `Managed Standby = FALSE`). Whether a bounded drain pointed at an Oracle standby fails loud or mines is unknown"),
    };
    CdcFailoverToAnotherMemberPostgres => {
        matrix: Cdc,
        id: "cdc_failover_to_another_member_postgres",
        what: "PostgreSQL failover, the SAME config pointed at another member of the cluster: with `cdc.checkpoint` the missing slot is refused and no part is written. Two strict known defects beside it: without a checkpoint a new slot is created with only a warning and the rows written during the switch are not captured (a_pg_failover_to_the_standby_without_a_checkpoint_loses_the_rows_written_during_the_switch); following the failover is not implemented (pg_cdc_follows_a_failover_to_the_standby).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "a_pg_failover_to_the_standby_with_a_checkpoint_is_refused_not_resumed_on_a_new_slot",
        }),
    };
    CdcFailoverToAnotherMemberOracle => {
        matrix: Cdc,
        id: "cdc_failover_to_another_member_oracle",
        what: "Oracle Data Guard failover: the SAME config pointed at another member after the switch.",
        codes: &[],
        body: Body::Open("cannot run on this stand, it needs an Oracle Data Guard standby, an Enterprise Edition feature the stand's Oracle Database Free image does not include (a licence, not a harness leg; measured 2026-10-08 on the stand: v$option reports `Oracle Data Guard = FALSE` and `Managed Standby = FALSE`). What a failover does to an Oracle CDC checkpoint is unknown; another database is refused (oracle_cdc_checkpoint_from_another_database_is_refused)"),
    };
    CdcFailoverToAnotherMemberMysql => {
        matrix: Cdc,
        id: "cdc_failover_to_another_member_mysql",
        what: "MySQL failover, the SAME config pointed at another member of the cluster: refused with RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT by server identity, checkpoint unmoved and no part written; following the failover by GTID is a strict known defect (cdc_follows_a_failover_to_another_cluster_member_by_gtid).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_replica.rs",
            test: "a_failover_to_another_cluster_member_is_refused_not_resumed_at_foreign_coordinates",
        }),
    };
    CdcFailoverToAnotherMemberMssql => {
        matrix: Cdc,
        id: "cdc_failover_to_another_member_mssql",
        what: "SQL Server failover, the SAME config pointed at another member of the cluster: the secondary shares the primary's log, and the run resumes there after the primary's checkpoint with only the new change.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_checkpoint_follows_a_failover_to_the_secondary",
        }),
    };
    CdcFailoverToAnotherMemberMongo => {
        matrix: Cdc,
        id: "cdc_failover_to_another_member_mongo",
        what: "MongoDB failover, the SAME config pointed at another member of the cluster: the resume token lives in the replica set's shared oplog, so the stream continues on another member with every change exactly once; a primary election (stepdown) is not exercised, the stand's second member has priority 0.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mongo.rs",
            test: "mongo_cdc_follows_a_failover_to_another_replica_set_member",
        }),
    };
    CdcOversizedTransactionBailsLoudPostgres => {
        matrix: Cdc,
        id: "cdc_oversized_transaction_bails_loud_postgres",
        what: "PostgreSQL: a transaction over the per-transaction cap (RIVET_CDC_MAX_TX_ROWS) fails the run naming the cap and that a transaction is buffered whole, never a silent OOM or partial capture, when spilling is off (RIVET_CDC_SPILL_DIR=0). Otherwise the tail spills to disk (the *_past_the_memory_cap_* tests).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_pg_cdc_oversized_transaction_bails_loud_not_oom",
        }),
    };
    CdcOversizedTransactionBailsLoudMysql => {
        matrix: Cdc,
        id: "cdc_oversized_transaction_bails_loud_mysql",
        what: "MySQL: a transaction over the per-transaction cap fails the run naming the cap, that it is buffered whole and RIVET_CDC_MAX_TX_ROWS, when spilling is off (RIVET_CDC_SPILL_DIR=0).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mbt.rs",
            test: "roast_mysql_cdc_oversized_transaction_bails_loud_not_oom",
        }),
    };
    CdcOversizedTransactionBailsLoudMssql => {
        matrix: Cdc,
        id: "cdc_oversized_transaction_bails_loud_mssql",
        what: "SQL Server: a poll batch over the cap fails the run naming the cap and that one poll batch is buffered whole, when spilling is off (RIVET_CDC_SPILL_DIR=0).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mbt.rs",
            test: "roast_mssql_cdc_oversized_transaction_bails_loud_not_oom",
        }),
    };
    CdcOversizedTransactionBailsLoudOracle => {
        matrix: Cdc,
        id: "cdc_oversized_transaction_bails_loud_oracle",
        what: "Oracle: a one-row transaction past the byte cap (RIVET_CDC_MAX_TX_BYTES) is refused when spilling is off (RIVET_CDC_SPILL_DIR=0), and the next run reads it again, never skipped.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_byte_cap_counts_the_first_row_and_defers_not_drops",
        }),
    };
    CdcRebaselineRemedyRecovers => {
        matrix: Cdc,
        id: "cdc_rebaseline_remedy_recovers",
        what: "the re-baseline remedy a data-loss warning or refusal prints, followed as printed from the state that printed it, delivers what the stream lost (Oracle, after a TRUNCATE: the remedy's baseline holds only the row written after it, so no removed row stays live). PostgreSQL's trigger is the slot-created warning, a run the body records as a known defect: the row written in the gap is undelivered until the remedy.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "the_rebaseline_remedy_delivers_what_was_lost",
            stem: "cdc_rebaseline_remedy_recovers_the_lost_rows",
        }),
    };
    CdcLostFileCheckpointIsRefusedNotReanchoredMysql => {
        matrix: Cdc,
        id: "cdc_lost_file_checkpoint_is_refused_not_reanchored_mysql",
        what: "MySQL: a changes-only stream whose checkpoint file is gone while the state DB records that the export wrote it is refused (RIVET_SOURCE_CDC_CHECKPOINT_INVALID, exit 5) on every run, naming the re-baseline remedy; nothing is written and no checkpoint is recreated. PostgreSQL has no row here: its slot on the server is the anchor, and a missing slot is row `cdc_log_gone_before_first_changes_run`.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "mysql_lost_checkpoint_on_a_changes_only_stream_is_refused_not_reanchored",
        }),
    };
    CdcLostFileCheckpointIsRefusedNotReanchoredMssql => {
        matrix: Cdc,
        id: "cdc_lost_file_checkpoint_is_refused_not_reanchored_mssql",
        what: "SQL Server: a changes-only stream whose checkpoint file is gone while the state DB records that the export wrote it is refused (RIVET_SOURCE_CDC_CHECKPOINT_INVALID, exit 5) on every run, naming the re-baseline remedy; nothing is written and no checkpoint is recreated.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_lost_checkpoint_is_refused_not_reanchored",
        }),
    };
    CdcLostFileCheckpointIsRefusedNotReanchoredMongo => {
        matrix: Cdc,
        id: "cdc_lost_file_checkpoint_is_refused_not_reanchored_mongo",
        what: "MongoDB: a changes-only stream whose checkpoint file is gone while the state DB records that the export wrote it is refused (RIVET_SOURCE_CDC_CHECKPOINT_INVALID, exit 5) on every run, naming the re-baseline remedy; nothing is written and no checkpoint is recreated.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mongo.rs",
            test: "mongo_lost_checkpoint_is_refused_not_reanchored",
        }),
    };
    CdcLostFileCheckpointIsRefusedNotReanchoredOracle => {
        matrix: Cdc,
        id: "cdc_lost_file_checkpoint_is_refused_not_reanchored_oracle",
        what: "Oracle: a changes-only stream whose checkpoint file is gone while the state DB records that the export wrote it is refused (RIVET_SOURCE_CDC_CHECKPOINT_INVALID, exit 5) on every run, naming the re-baseline remedy; nothing is written and no checkpoint is recreated.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_lost_checkpoint_is_refused_not_reanchored",
        }),
    };
    CdcStateResetLiftsALostCheckpointRefusalMysql => {
        matrix: Cdc,
        id: "cdc_state_reset_lifts_a_lost_checkpoint_refusal_mysql",
        what: "MySQL: `rivet state reset` runs from the state that refused a lost checkpoint file, and the stream then runs again from the current position.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "mysql_state_reset_lifts_a_lost_checkpoint_refusal",
        }),
    };
    CdcStateResetLiftsALostCheckpointRefusalMssql => {
        matrix: Cdc,
        id: "cdc_state_reset_lifts_a_lost_checkpoint_refusal_mssql",
        what: "SQL Server: `rivet state reset` runs from the state that refused a lost checkpoint file, and the stream then runs again from the current position.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_state_reset_lifts_a_lost_checkpoint_refusal",
        }),
    };
    CdcStateResetLiftsALostCheckpointRefusalMongo => {
        matrix: Cdc,
        id: "cdc_state_reset_lifts_a_lost_checkpoint_refusal_mongo",
        what: "MongoDB: `rivet state reset` runs from the state that refused a lost checkpoint file, and the stream then runs again from the current position.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mongo.rs",
            test: "mongo_state_reset_lifts_a_lost_checkpoint_refusal",
        }),
    };
    CdcStateResetLiftsALostCheckpointRefusalOracle => {
        matrix: Cdc,
        id: "cdc_state_reset_lifts_a_lost_checkpoint_refusal_oracle",
        what: "Oracle: `rivet state reset` runs from the state that refused a lost checkpoint file, and the stream then runs again from the current position.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_state_reset_lifts_a_lost_checkpoint_refusal",
        }),
    };
    CdcTablePutBackIsRefusedUntilRebaselined => {
        matrix: Cdc,
        also: &[Matrix::FailLoud, Matrix::Sabotage],
        id: "cdc_table_put_back_is_refused_until_rebaselined",
        what: "a table taken out of `tables:` and put back is not continued over its old baseline: it is refused (RIVET_STATE_CDC_TABLE_REJOINED, exit 5) on every run until its files are moved out and its `cdc_snapshot` row deleted, and moving only the files is refused again; the next run re-reads the table and captures it again, and the destination then holds the source.",
        codes: &[codes::STATE_CDC_TABLE_REJOINED],
        needs: CDC_TABLES,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cdc.rs",
            body: "a_table_removed_from_tables_and_put_back_is_refused_until_rebaselined",
            stem: "cdc_table_removed_and_put_back_is_refused_until_rebaselined",
        }),
    };
    CdcTableSwitchedOverABaselineIsRefused => {
        matrix: Cdc,
        id: "cdc_table_switched_over_a_baseline_is_refused",
        what: "`table:` pointed at another table while the destination holds the first one's completed baseline is refused, twice, with nothing written; pointed back, the stream continues and delivers the row written meanwhile.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "a_table_switched_over_a_baseline_is_refused",
            stem: "cdc_table_switched_over_a_baseline_is_refused_then_continues",
        }),
    };
    CdcGrantsHiddenOnlyUpdateDeliversNoRowPostgres => {
        matrix: Cdc,
        id: "cdc_grants_hidden_only_update_delivers_no_row_postgres",
        what: "PostgreSQL (REPLICA IDENTITY FULL): under `columns_from: grants` an update that changes only a column the account may not read delivers no row, and the other changes arrive.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants_postgres.rs",
            test: "an_update_of_hidden_columns_only_is_not_delivered_under_a_full_row_image_in_cdc_postgres",
        }),
    };
    CdcGrantsHiddenOnlyUpdateDeliversNoHiddenValueOracle => {
        matrix: Cdc,
        id: "cdc_grants_hidden_only_update_delivers_no_hidden_value_oracle",
        what: "Oracle: under `columns_from: grants` an update that changes only an invisible column delivers the readable columns as they are and no hidden value (LogMiner is not asked for it, so it cannot be told from an update of a readable column).",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_cdc_column_grants_oracle.rs", test: "an_update_of_an_invisible_column_only_delivers_the_readable_row" }),
    };
    CdcGrantsHiddenOnlyUpdateDeliversNoRowMysql => {
        matrix: Cdc,
        id: "cdc_grants_hidden_only_update_delivers_no_row_mysql",
        what: "MySQL: under `columns_from: grants` an update of hidden columns only delivers no row and the checkpoint follows its commit (needs an exclusive stand).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants.rs",
            test: "an_update_of_hidden_columns_only_advances_the_checkpoint_mysql",
        }),
    };
    CdcGrantsHiddenOnlyUpdateDeliversNoRowMssql => {
        matrix: Cdc,
        id: "cdc_grants_hidden_only_update_delivers_no_row_mssql",
        what: "SQL Server: under `columns_from: grants` an update of hidden columns only delivers no row, and the next change is delivered.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants_mssql.rs",
            test: "an_update_of_hidden_columns_only_delivers_no_row_and_the_next_change_is_delivered_mssql",
        }),
    };
    CdcGrantsHiddenOnlyUpdateDeliversNoRowMongo => {
        matrix: Cdc,
        id: "cdc_grants_hidden_only_update_delivers_no_row_mongo",
        what: "MongoDB: under a view account an update of hidden fields only delivers no row, and the checkpoint moves past it.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants_mongo.rs",
            test: "an_update_of_hidden_fields_only_advances_the_checkpoint_mongo",
        }),
    };
    CdcGrantsNoHiddenValueReachesADeliveredChange => {
        matrix: Cdc,
        id: "cdc_grants_no_hidden_value_reaches_a_delivered_change",
        what: "under `columns_from: grants` (MongoDB: a view account) a CDC run delivers no column or field the account may not read, by name or value, from the baseline or from an insert, update or delete, and the readable ones arrive. SQL Server reads a capture instance that holds exactly the granted columns; Oracle's hidden column is INVISIBLE and no statement rivet sends names it.",
        codes: &[],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cdc_column_grants.rs",
            body: "a_stream_under_column_grants_hides_the_rest",
            stem: "a_cdc_run_under_column_grants_delivers_no_hidden_value",
        }),
    };
    CdcMysqlGrantsStatementNamingACapturedTableIsRefused => {
        matrix: Cdc,
        id: "cdc_mysql_grants_statement_naming_a_captured_table_is_refused",
        what: "MySQL binlog statements: under `columns_from: grants` a statement that retypes a column of a captured table, or adds one with a default, stops the stream before it, naming the table and the remedy, and the printed remedy gets past it.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants.rs",
            test: "a_column_retyped_or_added_with_a_default_is_refused_naming_the_table_and_the_remedy_mysql",
        }),
    };
    CdcMysqlGrantsStatementThatChangesNoColumnIsReadPast => {
        matrix: Cdc,
        id: "cdc_mysql_grants_statement_that_changes_no_column_is_read_past",
        what: "MySQL binlog statements: under `columns_from: grants` a statement naming a captured table that changes no column and no stored value (an index added, renamed or dropped, OPTIMIZE TABLE, a table comment, a nullable column added without a default) is read past, and the changes before and after it are delivered; a column change beside or after such a statement still stops the stream.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants.rs",
            test: "only_a_statement_that_changes_no_column_and_no_row_is_read_past_under_the_policy_mysql",
        }),
    };
    CdcMysqlGrantsTruncateSpelledInAnotherCaseOrFoldedCharacterIsRefused => {
        matrix: Cdc,
        id: "cdc_mysql_grants_truncate_spelled_in_another_case_or_folded_character_is_refused",
        what: "MySQL binlog statements: under `columns_from: grants` on a server with lower_case_table_names other than 0 a TRUNCATE of a captured table spelled in capitals or with a character the server folds (the Kelvin sign for k, U+0130 for i) is refused with RIVET_SOURCE_CDC_UNDECODABLE (exit 5); with lower_case_table_names=0 a Kelvin or U+0130 spelling names another table and is delivered as before, while capitals are still refused.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants.rs",
            test: "a_truncate_spelled_with_a_character_the_server_folds_is_refused_under_the_policy_mysql",
        }),
    };
    CdcMysqlGrantsTruncateSpelledInAMultibyteClientCharacterSetIsRefused => {
        matrix: Cdc,
        id: "cdc_mysql_grants_truncate_spelled_in_a_multibyte_client_character_set_is_refused",
        what: "MySQL binlog statements: under `columns_from: grants` on a server that folds case a TRUNCATE of a captured table written in a multibyte client character set with a character the server folds (gb18030 Kelvin 0x8136BF32, gb18030 U+0130 0x81309032, ujis U+0130 0x8FAAC4) is refused: the statement is matched on the bytes it was logged with.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants.rs",
            test: "a_truncate_spelled_with_a_multibyte_character_the_server_folds_is_refused_under_the_policy_mysql",
        }),
    };
    CdcMysqlGrantsColumnRenameUnderAFoldedSpellingIsRefused => {
        matrix: Cdc,
        id: "cdc_mysql_grants_column_rename_under_a_folded_spelling_is_refused",
        what: "MySQL binlog statements: under `columns_from: grants` on a server that folds case a RENAME COLUMN or a column swap on a captured table spelled with a folded character is refused with RIVET_SOURCE_CDC_UNDECODABLE and not delivered as nothing.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants.rs",
            test: "a_column_renamed_or_swapped_under_a_folded_spelling_is_refused_mysql",
        }),
    };
    CdcMysqlGrantsNonAsciiCommentOnAnUncapturedTableIsNotRefused => {
        matrix: Cdc,
        id: "cdc_mysql_grants_non_ascii_comment_on_an_uncaptured_table_is_not_refused",
        what: "MySQL binlog statements: under `columns_from: grants` creating and then altering an uncaptured table, with a comment in Chinese or Cyrillic text, is not refused, and the captured table's changes are delivered.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants.rs",
            test: "a_non_ascii_comment_on_an_uncaptured_table_is_met_as_before_under_the_policy_mysql",
        }),
    };
    CdcMysqlGrantsUncapturedRenameUnderAGbkClientIsNotRefused => {
        matrix: Cdc,
        id: "cdc_mysql_grants_uncaptured_rename_under_a_gbk_client_is_not_refused",
        what: "MySQL binlog statements: under `columns_from: grants` a CREATE, RENAME and DROP of uncaptured tables whose name holds a GBK character with a backtick trail byte (0x81 0x60) are not refused.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants.rs",
            test: "an_uncaptured_table_renamed_under_a_two_byte_name_whose_trail_is_a_backtick_is_met_as_before_mysql",
        }),
    };
    CdcMysqlGrantsDroppedDatabaseWithACapturedTableStopsAsBefore => {
        matrix: Cdc,
        id: "cdc_mysql_grants_dropped_database_with_a_captured_table_stops_as_before",
        what: "MySQL binlog statements: under `columns_from: grants` dropping the database that holds a captured table stops the next run with RIVET_SOURCE_COLUMNS_UNREADABLE (exit 1); re-creating the table, granting its columns and re-baselining gets past it.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants.rs",
            test: "a_database_dropped_with_a_captured_table_is_met_as_before_by_the_unreadable_columns_stop_mysql",
        }),
    };
    CdcMssqlGrantsACaptureWiderThanTheGrantsOrAMissingKeyIsRefused => {
        matrix: Cdc,
        id: "cdc_mssql_grants_a_capture_wider_than_the_grants_or_a_missing_key_is_refused",
        what: "SQL Server capture instances: under `columns_from: grants` a capture instance that holds a column the login may not SELECT is refused with RIVET_SOURCE_CDC_PREREQUISITE (exit 1) naming the column and `@captured_column_list`, one that leaves a granted column out is refused with the same code before any part is written, the narrowed instance delivers, and a key column the login may not SELECT is refused with RIVET_SOURCE_COLUMNS_UNREADABLE (exit 1).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants_mssql.rs",
            test: "a_column_grant_login_is_refused_for_a_capture_wider_than_its_grant_or_a_missing_key_mssql",
        }),
    };
    CdcMssqlGrantsAColumnRevokedBetweenRunsIsRefusedByTheNextRun => {
        matrix: Cdc,
        id: "cdc_mssql_grants_a_column_revoked_between_runs_is_refused_by_the_next_run",
        what: "SQL Server capture instances: a column revoked from the login between two runs: the next run is refused with RIVET_SOURCE_CDC_PREREQUISITE (exit 1) and delivers nothing of the revoked column.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants_mssql.rs",
            test: "a_column_revoked_between_runs_is_refused_by_the_next_run_mssql",
        }),
    };
    CdcMssqlGrantsARevokeDuringARunIsRefusedByCodeAndDeliversNothingOfTheColumn => {
        matrix: Cdc,
        id: "cdc_mssql_grants_a_revoke_during_a_run_is_refused_by_code_and_delivers_nothing_of_the_column",
        what: "SQL Server capture instances: a column revoked while a run is open: the run is refused with RIVET_SOURCE_CDC_GRANTS_CHANGED (exit 2) naming the lost column, nothing of the batch is delivered, and the next run is refused by the capture-instance check.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants_mssql.rs",
            test: "a_revoke_during_a_run_is_refused_by_code_and_delivers_nothing_of_the_column_mssql",
        }),
    };
    CdcMssqlGrantsABatchReadNamesItsColumns => {
        matrix: Cdc,
        id: "cdc_mssql_grants_a_batch_read_names_its_columns",
        what: "SQL Server capture instances: under `columns_from: grants` full, chunked and incremental batch reads of a column-grant login pass `rivet check`, read every row and deliver no hidden column.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_column_grants_mssql.rs",
            test: "a_column_grant_login_reads_only_its_columns_in_every_batch_mode_mssql",
        }),
    };
    CdcMysqlATruncateSpelledInAnotherCaseStopsTheStreamOnAFoldingServer => {
        matrix: Cdc,
        id: "cdc_mysql_a_truncate_spelled_in_another_case_stops_the_stream_on_a_folding_server",
        what: "MySQL binlog statements: without `columns_from: grants` on a server with lower_case_table_names other than 0 a TRUNCATE of a captured table spelled in another case is refused with RIVET_SOURCE_CDC_TRUNCATED.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "a_truncate_spelled_in_another_case_stops_the_stream_on_a_folding_server_mysql",
        }),
    };
    CdcMysqlATruncateSpelledWithACharacterTheServerFoldsStopsTheStream => {
        matrix: Cdc,
        id: "cdc_mysql_a_truncate_spelled_with_a_character_the_server_folds_stops_the_stream",
        what: "MySQL binlog statements: without `columns_from: grants` on a server with lower_case_table_names other than 0 a TRUNCATE of a captured table spelled with a folded character (the Kelvin sign for k, U+0130 for i) is refused with RIVET_SOURCE_CDC_TRUNCATED.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "a_truncate_spelled_with_a_character_the_server_folds_stops_the_stream_mysql",
        }),
    };
    CdcMysqlADropSpelledInAnotherCaseStopsTheStreamOnAFoldingServer => {
        matrix: Cdc,
        id: "cdc_mysql_a_drop_spelled_in_another_case_stops_the_stream_on_a_folding_server",
        what: "MySQL binlog statements: without `columns_from: grants` on a server with lower_case_table_names other than 0 dropping a captured table spelled in another case is refused with RIVET_SOURCE_CDC_TRUNCATED.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "a_drop_spelled_in_another_case_stops_the_stream_on_a_folding_server_mysql",
        }),
    };
    CdcMysqlAStatementLoggedWriteInAnotherCaseStopsTheStreamOnAFoldingServer => {
        matrix: Cdc,
        id: "cdc_mysql_a_statement_logged_write_in_another_case_stops_the_stream_on_a_folding_server",
        what: "MySQL binlog statements: without `columns_from: grants` on a server with lower_case_table_names other than 0 a statement-format write to a captured table spelled in another case stops the stream instead of being delivered as nothing.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "a_statement_logged_write_in_another_case_stops_the_stream_on_a_folding_server_mysql",
        }),
    };
    CdcMysqlADatabaseDroppedWithACapturedTableStopsTheStream => {
        matrix: Cdc,
        id: "cdc_mysql_a_database_dropped_with_a_captured_table_stops_the_stream",
        what: "MySQL binlog statements: dropping the database (or schema) that holds a captured table is refused with RIVET_SOURCE_CDC_TRUNCATED, also spelled in another case on a folding server.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "a_database_dropped_with_a_captured_table_stops_the_stream_mysql",
        }),
    };
    CdcMysqlOnAServerThatKeepsCaseADatabaseSpelledInAnotherCaseIsAnotherDatabaseAndLeavesTheStreamRunning => {
        matrix: Cdc,
        id: "cdc_mysql_on_a_server_that_keeps_case_a_database_spelled_in_another_case_is_another_database_and_leaves_the_stream_running",
        what: "MySQL binlog statements: on a server that keeps case, a TRUNCATE, and dropping a database, spelled in another case leave the stream running.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "on_a_server_that_keeps_case_a_database_spelled_in_another_case_is_another_database_and_leaves_the_stream_running_mysql",
        }),
    };
    CdcMysqlAPartitionRemovedFromACapturedTableStopsTheStream => {
        matrix: Cdc,
        id: "cdc_mysql_a_partition_removed_from_a_captured_table_stops_the_stream",
        what: "MySQL binlog statements: TRUNCATE PARTITION, DROP PARTITION and EXCHANGE PARTITION (with and without validation) on a captured table, and a tablespace imported into one, are refused with RIVET_SOURCE_CDC_TRUNCATED.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "a_partition_removed_from_a_captured_table_stops_the_stream_mysql",
        }),
    };
    CdcMysqlAPartitionedTableExchangedWithACapturedTableStopsTheStream => {
        matrix: Cdc,
        id: "cdc_mysql_a_partitioned_table_exchanged_with_a_captured_table_stops_the_stream",
        what: "MySQL binlog statements: an EXCHANGE PARTITION on another table that swaps a captured table in is refused with RIVET_SOURCE_CDC_TRUNCATED.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "a_partitioned_table_exchanged_with_a_captured_table_stops_the_stream_mysql",
        }),
    };
    CdcMysqlACapturedTableRenamedAwayOrReplacedByARenameStopsTheStream => {
        matrix: Cdc,
        id: "cdc_mysql_a_captured_table_renamed_away_or_replaced_by_a_rename_stops_the_stream",
        what: "MySQL binlog statements: RENAME TABLE and ALTER TABLE ... RENAME that take a captured table's name away or give it to another table are refused with RIVET_SOURCE_CDC_TRUNCATED, also when the copy carries the gh-ost name of another table.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "a_captured_table_renamed_away_or_replaced_by_a_rename_stops_the_stream",
        }),
    };
    CdcMysqlTheCutOverOfGhOstAndPtOscLeavesTheStreamRunning => {
        matrix: Cdc,
        id: "cdc_mysql_the_cut_over_of_gh_ost_and_pt_osc_leaves_the_stream_running",
        what: "MySQL binlog statements: the rename that swaps in the copy gh-ost (`_<table>_gho`) or pt-online-schema-change (`_<table>_new`) made of a captured table leaves the stream running, and the rows written after it are delivered.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "the_cut_over_of_gh_ost_and_pt_osc_leaves_the_stream_running",
        }),
    };
    CdcMysqlTheSameStatementsOnTablesTheExportDoesNotCaptureLeaveTheStreamRunning => {
        matrix: Cdc,
        id: "cdc_mysql_the_same_statements_on_tables_the_export_does_not_capture_leave_the_stream_running",
        what: "MySQL binlog statements: TRUNCATE, partition and DROP statements on tables the export does not capture leave the stream running.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "the_same_statements_on_tables_the_export_does_not_capture_leave_the_stream_running_mysql",
        }),
    };
    CdcMysqlTheRebaselineAPartitionStopPrintsDeliversTheRowsTheSourceHolds => {
        matrix: Cdc,
        id: "cdc_mysql_the_rebaseline_a_partition_stop_prints_delivers_the_rows_the_source_holds",
        what: "MySQL binlog statements: the re-baseline a partition stop prints is followed and gets past the stop.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mysql_statement_seam.rs",
            test: "the_rebaseline_a_partition_stop_prints_delivers_the_rows_the_source_holds_mysql",
        }),
    };
    CdcDrainReleasesPinnedWal => {
        matrix: Cdc,
        id: "cdc_drain_releases_pinned_wal",
        what: "PostgreSQL slot retention: an un-consumed slot pins WAL, and a bounded drain advances `confirmed_flush_lsn` past the multi-MB backlog, read from the server's pg_replication_slots.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "roast_pg_cdc_drain_releases_pinned_wal_and_advances_xmin",
        }),
    };
    CdcNamesHoldingSeparators => {
        matrix: Cdc,
        id: "cdc_names_holding_separators",
        what: "PostgreSQL text wire: a relation in a schema whose name holds `: ` delivers its inserts, update and delete, never cut at the first separator.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "pg_cdc_a_relation_name_holding_colon_space_is_delivered_not_dropped",
        }),
    };
    CdcSteadyStateSourceConnections => {
        matrix: Cdc,
        id: "cdc_steady_state_source_connections",
        what: "a steady-state CDC run opens at most two source connections, the run's own and the change stream's (MongoDB at most six).",
        codes: &[],
        needs: CDC,
        body: Body::LiveSourceFirst(LiveBody {
            file: "tests/live/live_cdc_axis.rs",
            body: "a_steady_run_opens_no_extra_connection",
            stem: "cdc_steady_state_run_opens_no_extra_source_connection",
        }),
    };
    CdcFlatIdLabel => {
        matrix: Cdc,
        id: "cdc_flat_id_label",
        what: "MongoDB: the flat `_id` column is labelled by the BSON type the collection holds (ObjectId exact, numbers and strings as a logical string), not as an exact ObjectId.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_mongo.rs",
            test: "mongo_cdc_flat_id_is_labelled_by_the_bson_types_the_collection_holds",
        }),
    };
    CdcSessionOpenCatalogCost => {
        matrix: Cdc,
        id: "cdc_session_open_catalog_cost",
        what: "PostgreSQL: a CDC session open reads the type catalog for the captured tables only, so the tuples it reads do not grow with a thousand uncaptured tables; a_user_type_named_like_a_cast_target_leaves_a_batch_export_unchanged grades the batch statements.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source-pg/src/source/postgres/cdc/live_types.rs",
            test: "live_a_session_open_does_not_read_the_types_of_uncaptured_tables",
        }),
    };
    CliInitModeFull => {
        matrix: CliFlag,
        also: &[Matrix::OperatorContract],
        id: "init_mode_forced_full",
        flag: "--mode",
        what: "`rivet init --mode <mode>` forces the scaffolded extraction mode: the config `--mode full` writes runs as written.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Full)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "the_config_init_writes_runs_full",
            stem: "the_config_init_writes_runs_full",
        }),
    };
    CliInitModeIncremental => {
        matrix: CliFlag,
        also: &[Matrix::OperatorContract],
        id: "init_mode_forced_incremental",
        what: "The config `rivet init --mode incremental` writes runs as written.",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "the_config_init_writes_runs_incremental",
            stem: "the_config_init_writes_runs_incremental",
        }),
    };
    CliInitModeChunked => {
        matrix: CliFlag,
        also: &[Matrix::OperatorContract],
        id: "init_mode_forced_chunked",
        what: "The config `rivet init --mode chunked` writes runs as written.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "the_config_init_writes_runs_chunked",
            stem: "the_config_init_writes_runs_chunked",
        }),
    };
    CliInitModeCdc => {
        matrix: CliFlag,
        also: &[Matrix::OperatorContract],
        id: "init_mode_forced_cdc",
        what: "The config `rivet init --mode cdc` writes runs as written, on SQL Server with the capture instance the catalog holds.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Cdc)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "the_config_init_writes_runs_cdc",
            stem: "the_config_init_writes_runs_cdc",
        }),
    };
    CliInitModeTimeWindowScaffold => {
        matrix: CliFlag,
        id: "init_mode_forced_time_window__scaffold",
        what: "The config `rivet init --mode time_window` scaffolds from PostgreSQL catalog facts names `time_column:` and `days_window:` (offline: no test runs that config).",
        codes: &[],
        body: Body::External(External {
            file: "src/init/yaml_scaffold/export_block.rs",
            test: "time_window_mode_scaffolds_time_column_and_days_window",
        }),
    };
    CliInitMongoRefusesSqlModes => {
        matrix: CliFlag,
        id: "init_mode_refused__mongo",
        what: "MongoDB: `rivet init --mode` incremental, chunked or time_window is refused with the modes MongoDB supports, and no config is written.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_init.rs",
            test: "init_mongo_refuses_a_forced_mode_mongo_cannot_run",
        }),
    };
    CliStrategyOnDistilledCatalog => {
        matrix: CliFlag,
        id: "strategy_selection_on_garbage_profile",
        what: "The `mode` / `chunk_by_key` / `cursor_column` scaffold of `rivet init` is a PURE function of catalog shape, locked for the whole distilled GARBAGE profile (bigint/int/unsigned PK -> keyset(id); PK beats a present timestamp cursor; small keyed table -> full below the 100k threshold) by the OFFLINE oracle. The decision does not read the engine.",
        codes: &[],
        body: Body::External(External {
            file: "src/init/catalog_replay.rs",
            test: "scaffold_strategy_matches_every_distilled_field_shape",
        }),
    };
    CliStrategyOnDistilledCatalogOracle => {
        matrix: CliFlag,
        id: "strategy_selection_on_garbage_profile__oracle_live_catalog",
        what: "Oracle: every distilled GARBAGE shape created on the server, `rivet init` reads Oracle's catalog and scaffolds the strategy the fixture expects, except the decimal-key shapes: `NUMBER(p,0)` is an integer key on Oracle, so they page by `keyset(ID)` where the fixture says `full`.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "init_scaffolds_every_distilled_field_shape_oracle",
        }),
    };
    CliNonIntegerChunkColumnBails => {
        matrix: CliFlag,
        id: "noninteger_chunk_column_bails",
        what: "GARBAGE + GOLDEN: an explicit `chunk_column` that is NOT integer-family (a text key, the #103 silent fractional-row-drop shape) is refused loudly, never range-chunked.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "run_non_integer_chunk_column_bail",
            stem: "stand_non_integer_chunk_column_bail",
        }),
    };
    CliNondefaultSchemaUnqualifiedPostgres => {
        matrix: CliFlag,
        id: "nondefault_schema_chunked__postgres",
        what: "PostgreSQL: an unqualified `table:` in a non-default schema, reached through search_path, is probed where it is read: range-chunks every row once with no can't-verify warning.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/chunking_stand.rs",
            test: "stand_chunked_nondefault_schema_is_probed_and_exports_all_postgres",
        }),
    };
    CliCurrentSchemaUnqualifiedOracle => {
        matrix: CliFlag,
        id: "nondefault_schema_chunked__oracle_current_schema",
        what: "Oracle: an unqualified `table:` another schema owns, reached through the session's CURRENT_SCHEMA, range-chunks every row once.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "chunked_over_an_unqualified_table_resolved_through_current_schema_oracle",
        }),
    };
    CliWideTableIntrospectionMssql => {
        matrix: CliFlag,
        id: "wide_table_introspection__mssql",
        what: "GARBAGE, SQL Server: a table wide enough that STRING_AGG over its column names exceeds 8000 bytes (Msg 9829, #21) still plans and exports chunked. PostgreSQL and MySQL read catalog rows with no STRING_AGG, so they have no such cap.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/chunking_stand.rs",
            test: "stand_wide_table_introspection_mssql",
        }),
    };
    CliWideTableOracle => {
        matrix: CliFlag,
        id: "wide_table_introspection__oracle_thousand_columns",
        what: "Oracle: a 1000-column table with a LOB pages by key, and the zero-length-as-NULL degradation is warned.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "a_thousand_column_table_with_a_lob_pages_by_key",
        }),
    };
    CliTimeWindow => {
        matrix: CliFlag,
        id: "time_window_bounded_range",
        what: "GOLDEN: `mode: time_window` with a 40-day window over rows dated today, 30 and 60 days ago exports the first two dates and none of the third.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::TimeWindow)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "a_time_window_exports_only_the_rows_inside_it",
            stem: "stand_time_window",
        }),
    };
    CliTimeWindowOracleColumnTypes => {
        matrix: CliFlag,
        id: "time_window_date_and_timestamp_columns__oracle",
        what: "Oracle: `mode: time_window` on DATE and TIMESTAMP columns reads only the rows inside the window.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "time_window_on_date_and_timestamp_reads_only_the_window",
        }),
    };
    CliTimeWindowNumericHint => {
        matrix: CliFlag,
        id: "time_window_numeric_from_the_catalog__postgres",
        what: "PostgreSQL: a `mode: time_window` export over `query:` with an undeclared NUMERIC column takes its type from the catalog and succeeds with no override.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_catalog_hints.rs",
            test: "time_window_resolves_numeric_via_base_catalog_hint",
        }),
    };
    CliKeysetKeyTypeExtractable => {
        matrix: CliFlag,
        id: "keyset_key_type_extractable",
        what: "GARBAGE (dogfood): `chunk_by_key` on a key type the keyset cursor cannot read (`decimal`/`numeric`) is refused at plan time naming the type, with no row written.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/chunking_stand.rs",
            body: "run_keyset_decimal_key_bails",
            stem: "stand_keyset_decimal_key_bails",
        }),
    };
    CliMongoParallelNeedsPageSize => {
        matrix: CliFlag,
        id: "mongo_parallel_needs_page_size",
        what: "MongoDB: `parallel: N` on a `mode: full` export without `source.mongo.page_size` is planned as one snapshot; with it, as keyset pages.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-plan/src/plan/build.rs",
            test: "full_strategy_mongo_parallel_without_page_size_is_snapshot_and_warns",
        }),
    };
    UrlUserinfoRoundtripMssql => {
        matrix: UrlSafety,
        id: "userinfo_roundtrip__mssql",
        what: "SQL Server: a structured user with a backslash and a password with / : @ ? # ! % come back as exact plaintext from build_url_from_fields -> parse_mssql_url (round 1 regressed here).",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source-mssql/src/mssql/mod.rs",
            test: "mssql_url_from_fields_roundtrips_through_parse_mssql_url",
        }),
    };
    UrlUserinfoRoundtripOracle => {
        matrix: UrlSafety,
        id: "userinfo_roundtrip__oracle",
        what: "Oracle: a structured user and password come back as exact plaintext (/ : @ ? # ! %) from build_url_from_fields -> parse_oracle_url.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source-oracle/src/source/oracle/mod.rs",
            test: "oracle_url_from_fields_roundtrips_through_parse_oracle_url",
        }),
    };
    UrlEncodeUserinfoAtConstruction => {
        matrix: UrlSafety,
        id: "encode_userinfo_at_construction",
        what: "build_url_from_fields percent-encodes / : @ ? # of the password, so a raw delimiter cannot make the URL ambiguous or defeat redaction (PostgreSQL URL; one USERINFO encode set serves every scheme).",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/source.rs",
            test: "build_url_percent_encodes_userinfo_so_delimiters_cant_leak",
        }),
    };
    UrlRedactDelimiterPasswordEveryScheme => {
        matrix: UrlSafety,
        id: "redact_delimiter_password_every_engine_scheme",
        what: "The general log redactor masks a password holding a URL delimiter under every scheme and scheme alias of `SourceType::ALL`.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/capability.rs",
            test: "every_engine_scheme_hides_a_password_with_a_delimiter_in_it",
        }),
    };
    UrlRedactDelimiterPasswordGeneral => {
        matrix: UrlSafety,
        id: "redact_delimiter_password_general",
        what: "The general log redactor masks a password in a postgresql:// URL holding a raw / ? # @ :, with and without a stray `@` in the query, bare, in an error and in a log line.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/redact.rs",
            test: "redact_secrets_url_safety_matrix",
        }),
    };
    UrlRedactQueryPasswordKeyAnySpelling => {
        matrix: UrlSafety,
        id: "redact_query_password_key_any_spelling",
        what: "A URL query pair whose key names a password is masked by the general redactor, whatever the key's case and whatever pair comes before it.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/redact.rs",
            test: "a_query_pair_whose_key_names_a_password_is_masked_in_any_case",
        }),
    };
    UrlQueryPairPasswordPercentEncodedKey => {
        matrix: UrlSafety,
        id: "query_pair_password_percent_encoded_key",
        what: "A query pair whose key is spelled with percent escapes (pass%77ord, %70wd) is read decoded and its value masked by the general redactor; a key that decodes to a non-secret stays.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/redact.rs",
            test: "a_percent_encoded_query_key_that_names_a_password_is_masked",
        }),
    };
    UrlRedactKeywordValuePasswordGeneral => {
        matrix: UrlSafety,
        id: "redact_keyword_value_password_general",
        what: "The general redactor masks the password of a keyword/value string in every grammar: whitespace-ended (libpq), `;`-ended (ADO, JDBC), quoted and braced (ODBC), whatever the password is made of (@ / ? # = & : ; ' \" { , )).",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/redact.rs",
            test: "redact_secrets_keyword_value_matrix",
        }),
    };
    UrlKeywordValuePasswordReachesNoSink => {
        matrix: UrlSafety,
        id: "keyword_value_password_reaches_no_sink",
        what: "End to end on a command that fails before a server answers, on every engine: the password of every keyword/value form is in no sink: stdout, stderr, --json-errors, doctor (text and --json), init, the state DB, .rivet/runs reports.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/keyword_value_credentials.rs",
            test: "a_keyword_value_password_reaches_no_sink_on_any_engine",
        }),
    };
    UrlQueryPairPasswordReachesNoSink => {
        matrix: UrlSafety,
        id: "query_pair_password_reaches_no_sink",
        what: "End to end on a command that fails before a server answers, on every engine: a password written as a URL query pair (password, PASSWORD, Password, pass%77ord, a percent-encoded value, sslpassword, a pair after another) is in no sink.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/keyword_value_credentials.rs",
            test: "a_query_pair_password_reaches_no_sink_on_any_engine",
        }),
    };
    UrlKeywordValueStringStillConnectsPostgres => {
        matrix: UrlSafety,
        id: "keyword_value_string_still_connects__postgres",
        what: "PostgreSQL: a keyword/value string authenticates and delivers every row, unquoted and quoted with a space, and its password is in no sink of the succeeding path.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/sec_keyword_value_credentials.rs",
            test: "a_libpq_keyword_value_string_authenticates_and_its_password_reaches_no_sink",
        }),
    };
    UrlKeywordValueStringIsRefusedMssql => {
        matrix: UrlSafety,
        id: "keyword_value_string_is_refused__mssql",
        what: "SQL Server: a JDBC-property or ADO string is refused as before, and the refusal names it with the password masked.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source-mssql/src/mssql/mod.rs",
            test: "a_keyword_value_string_is_refused_and_its_error_redacts_the_password",
        }),
    };
    UrlKeywordValueStateScopeAdopted => {
        matrix: UrlSafety,
        id: "keyword_value_state_scope_adopted",
        what: "A cursor stored under a scope key that holds the unmasked password of a keyword/value string is adopted by the masked scope, not orphaned; another source and another export are untouched.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/cursor.rs",
            test: "a_cursor_stored_with_its_password_unmasked_is_adopted_by_the_masked_scope",
        }),
    };
    UrlAtSignAfterTheAuthority => {
        matrix: UrlSafety,
        id: "at_sign_after_the_authority",
        what: "An `@` in a URL's query or fragment is not a userinfo end: two hosts never share a source state key, on every engine's scheme.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/source.rs",
            test: "an_at_sign_after_the_authority_does_not_make_two_hosts_one_source",
        }),
    };
    UrlAtSignAfterTheAuthorityMssqlParser => {
        matrix: UrlSafety,
        id: "at_sign_after_the_authority__mssql_parser",
        what: "SQL Server: the URL parser never dials a host other than the one the loopback gate reads; an `@` only in the path is refused.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-source-mssql/src/mssql/mod.rs",
            test: "the_loopback_gate_and_the_parser_dial_the_same_host",
        }),
    };
    UrlAtSignAfterTheAuthorityUpgrade => {
        matrix: UrlSafety,
        id: "at_sign_after_the_authority_upgrade",
        what: "A cursor stored by an earlier release under the key an `@` in the query produced is refused under the key of the same URL now with RIVET_STATE_CURSOR_SOURCE_RESPELLED, and `rivet state accept` continues from it (a PostgreSQL URL).",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/cursor.rs",
            test: "a_cursor_stored_under_the_old_at_in_query_key_is_refused_then_accepted",
        }),
    };
    UrlAtSignAfterTheAuthorityLivePostgres => {
        matrix: UrlSafety,
        id: "at_sign_after_the_authority_live__postgres",
        what: "PostgreSQL: two source URLs that differ before an `@` in their query are two sources: the second, delivered to a destination of its own, holds the table whole.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mode_transition.rs",
            test: "two_hosts_with_an_at_in_the_query_are_two_sources_postgres",
        }),
    };
    UrlQueryPairPasswordStateUrl => {
        matrix: UrlSafety,
        id: "query_pair_password_state_url",
        what: "A RIVET_STATE_URL whose password is a query pair, at a state that answers: check, doctor, init and state copy (its note and its not-empty refusal) print it masked or not at all.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/sec_state_url_query_password.rs",
            test: "a_query_pair_password_in_the_state_url_reaches_no_output",
        }),
    };
    UrlQueryPairPasswordStateUrlDead => {
        matrix: UrlSafety,
        id: "query_pair_password_state_url_dead",
        what: "A RIVET_STATE_URL whose password is a query pair, at a state that does not answer: check, doctor, init and state copy print something, and never the password.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/sec_state_url_query_password.rs",
            test: "a_query_pair_password_in_a_dead_state_url_reaches_no_output",
        }),
    };
    UrlQueryPairPasswordStateCopyNote => {
        matrix: UrlSafety,
        id: "query_pair_password_state_copy_note",
        what: "The note `rivet state copy --to <pg url>` prints holds no query-pair password of the target URL.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/copy.rs",
            test: "the_done_note_holds_no_query_password_of_the_target",
        }),
    };
    UrlQueryPairPasswordSourceUrlSucceedingPathPostgres => {
        matrix: UrlSafety,
        id: "query_pair_password_source_url_succeeding_path__postgres",
        what: "PostgreSQL: a source URL whose password is a query pair, at a server that answers, is named by check, doctor, plan and run without the password.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/sec_state_url_query_password.rs",
            test: "a_query_pair_password_in_the_source_url_reaches_no_output",
        }),
    };
    UrlMaskedPlanNeedsARecoveryPath => {
        matrix: UrlSafety,
        id: "masked_plan_needs_a_recovery_path",
        what: "The gate of `rivet apply` refuses a plan whose source URL or keyword/value string holds a masked password and names the `url_env` remedy, unless the plan holds another way to the credential (url_env, password_env, a secret reference, host with user).",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/apply_cmd.rs",
            test: "redacted_url_gate_requires_a_recovery_path",
        }),
    };
    LoadLoadModeOfEveryExportMode => {
        matrix: LoadMode,
        id: "load_mode_of_every_export_mode",
        what: "Every mode: which load mode an export gets, for every `ExportMode` with and without `keyset_incremental`: `cdc` loads as cdc, `incremental` as incremental, `chunked` as incremental only with `keyset_incremental`, everything else as full.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load_settings.rs",
            test: "load_mode_of_every_mode_with_and_without_keyset_incremental",
        }),
    };
    LoadFullLoadsTheNewestSnapshotOnly => {
        matrix: LoadMode,
        id: "full_loads_the_newest_snapshot_only",
        what: "full: of several staged runs `latest_full` selects the one that finished last, never all of them.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "latest_full_picks_the_newest_snapshot_not_all",
        }),
    };
    LoadFullSelectionReadsNoLedger => {
        matrix: LoadMode,
        id: "full_selection_reads_no_ledger",
        what: "full: `latest_full` selects the newest of two runs from the runs alone; it is given no record of what is already loaded.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "latest_full_re_materializes_even_when_the_latest_is_already_loaded",
        }),
    };
    LoadFullSelectsNothingFromAnEmptyStaging => {
        matrix: LoadMode,
        id: "full_selects_nothing_from_an_empty_staging",
        what: "full: `latest_full` of no staged runs selects nothing.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "latest_full_of_no_staged_runs_is_empty_so_the_caller_no_ops_without_truncating",
        }),
    };
    LoadModeFullEmptyStagingKeepsTheTable => {
        matrix: LoadMode,
        id: "full_empty_staging_keeps_the_table",
        what: "full: a second load into ClickHouse after `cleanup_source` removed the loaded parts, and a load after the next run's whole staged prefix was deleted before it was loaded, exit 0 and leave the table with the source's rows.",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_full_load_over_an_empty_staging_leaves_the_clickhouse_table_as_it_was",
        }),
    };
    LoadContinuedKeyRunPlansAsAppend => {
        matrix: LoadMode,
        id: "continued_key_run_plans_as_append",
        what: "incremental: a MongoDB `mode: full` export with `source.mongo.resume` plans an append ordered by `_id`; without `resume` it plans a full load with no cursor.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/plan.rs",
            test: "a_mongo_resume_export_plans_an_append_ordered_by_its_id",
        }),
    };
    LoadContinuedKeyRunLoadsAsAppend => {
        matrix: LoadMode,
        id: "continued_key_run_loads_as_append",
        what: "incremental: MongoDB `source.mongo.resume` into ClickHouse: the second run's 500 new documents join the first 2000, and the table holds the collection's ids.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_mongo_resume_export_into_clickhouse_accumulates_every_run",
        }),
    };
    LoadAppendSelectsOnlyTheNewRunsParts => {
        matrix: LoadMode,
        id: "append_selects_only_the_new_runs_parts",
        what: "Every mode: `select_load_keys` picks the part of the new run named by its manifest and not the file of the run already loaded.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "select_load_keys_picks_only_the_new_runs_parts",
        }),
    };
    LoadIncrementalViewRanksByCursor => {
        matrix: LoadMode,
        id: "incremental_view_ranks_by_cursor",
        what: "incremental: on BigQuery and Snowflake the current-state view ranks each key's rows by the cursor, NULL cursors last, has `__is_deleted` always FALSE and no delete logic, and drops the meta columns.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/cdc.rs",
            test: "inc_dedup_view_orders_by_cursor_and_never_tombstones_on_every_dialect",
        }),
    };
    LoadIncrementalViewServesARepairedRow => {
        matrix: LoadMode,
        id: "incremental_view_serves_a_repaired_row",
        what: "incremental: on every warehouse a log row with `__pos` and `__seq` set ranks at the cursor in `__pos`, so it wins over the versions up to there and loses to a later load; the ClickHouse live cell is `a_repaired_row_of_an_incremental_log_wins_until_the_next_load`.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/cdc.rs",
            test: "a_repaired_row_ranks_at_the_cursor_it_was_written_over_on_every_dialect",
        }),
    };
    LoadIncrementalViewQuotesIdentifiers => {
        matrix: LoadMode,
        id: "incremental_view_quotes_identifiers",
        what: "incremental: the current-state view quotes its names the BigQuery way, and holds no backtick on Snowflake.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/cdc.rs",
            test: "inc_dedup_view_quotes_identifiers_per_dialect",
        }),
    };
    LoadCdcViewRanksByPositionThenSeq => {
        matrix: LoadMode,
        id: "cdc_view_ranks_by_position_then_seq",
        what: "cdc: on BigQuery and Snowflake, for every source engine with a change log, the current-state view ranks each key by `__pos`, then `__seq`, keeps the first, and flags a delete instead of dropping it.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/cdc.rs",
            test: "every_warehouse_and_engine_orders_by_seq_last_and_drops_meta_columns",
        }),
    };
    LoadCdcViewKeepsSnapshotRowsLive => {
        matrix: LoadMode,
        id: "cdc_view_keeps_snapshot_rows_live",
        what: "cdc: on BigQuery and Snowflake, for every source engine with a change log, a snapshot row (NULL `__op` and `__pos`) reads as live and ranks below every change.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/cdc.rs",
            test: "snapshot_backfill_rows_are_live_and_rank_oldest_on_every_dialect",
        }),
    };
    LoadMongoChangeIsRankedByItsStampViewBigquery => {
        matrix: LoadMode,
        id: "mongo_change_is_ranked_by_its_stamp_view__bigquery",
        what: "cdc: the BigQuery view over a MongoDB change log whose resume tokens run against its stamps equals the source: rows rank by clusterTime, then ordinal, then token; a row with no clusterTime ranks below every stamped one.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo_order_warehouses.rs",
            test: "a_mongo_log_whose_tokens_run_against_its_stamps_ranks_by_the_stamps_in_the_view_bigquery",
        }),
    };
    LoadMongoChangeIsRankedByItsStampCompactBigquery => {
        matrix: LoadMode,
        id: "mongo_change_is_ranked_by_its_stamp_compact__bigquery",
        what: "cdc: `rivet compact` on BigQuery over a MongoDB buffer whose resume tokens run against its stamps leaves the base equal to the source; a row with no clusterTime ranks below every stamped one.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo_order_warehouses.rs",
            test: "a_mongo_log_whose_tokens_run_against_its_stamps_ranks_by_the_stamps_in_the_compact_bigquery",
        }),
    };
    LoadMongoChangeIsRankedByItsStampViewSnowflake => {
        matrix: LoadMode,
        id: "mongo_change_is_ranked_by_its_stamp_view__snowflake",
        what: "cdc: the Snowflake view over a MongoDB change log whose resume tokens run against its stamps equals the source: rows rank by clusterTime, then ordinal, then token; a row with no clusterTime ranks below every stamped one.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo_order_warehouses.rs",
            test: "a_mongo_log_whose_tokens_run_against_its_stamps_ranks_by_the_stamps_in_the_view_snowflake",
        }),
    };
    LoadMongoChangeIsRankedByItsStampCompactSnowflake => {
        matrix: LoadMode,
        id: "mongo_change_is_ranked_by_its_stamp_compact__snowflake",
        what: "cdc: `rivet compact` on Snowflake over a MongoDB buffer whose resume tokens run against its stamps leaves the base equal to the source; a row with no clusterTime ranks below every stamped one.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo_order_warehouses.rs",
            test: "a_mongo_log_whose_tokens_run_against_its_stamps_ranks_by_the_stamps_in_the_compact_snowflake",
        }),
    };
    LoadMongoReSnapshotOverTheStreamIsRefusedBigquery => {
        matrix: LoadMode,
        id: "mongo_re_snapshot_over_the_stream_is_refused__bigquery",
        what: "cdc: a MongoDB re-snapshot loaded into BigQuery over a change log that still holds the stream is refused with RIVET_LOAD_REBASELINE_OVER_CHANGES (exit 5) and the view is unchanged; after a TRUNCATE of the log the view equals the source. ClickHouse is graded in docs/fail-loud-matrix.yaml.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo_order_warehouses.rs",
            test: "a_mongo_re_snapshot_over_a_log_holding_the_stream_is_refused_until_truncated_bigquery",
        }),
    };
    LoadMongoReSnapshotOverTheStreamIsRefusedSnowflake => {
        matrix: LoadMode,
        id: "mongo_re_snapshot_over_the_stream_is_refused__snowflake",
        what: "cdc: a MongoDB re-snapshot loaded into Snowflake over a change log that still holds the stream is refused with RIVET_LOAD_REBASELINE_OVER_CHANGES (exit 5) and the view is unchanged; after a TRUNCATE of the log the view equals the source. ClickHouse is graded in docs/fail-loud-matrix.yaml.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo_order_warehouses.rs",
            test: "a_mongo_re_snapshot_over_a_log_holding_the_stream_is_refused_until_truncated_snowflake",
        }),
    };
    LoadReBaselineAfterALostLogWaitsForTheTruncateMysql => {
        matrix: LoadMode,
        id: "re_baseline_after_a_lost_log_waits_for_the_truncate__mysql",
        what: "cdc: a MySQL stream into ClickHouse is baselined again after its checkpoint and snapshot record are removed, with a key deleted and another updated in between: the load is refused with RIVET_LOAD_REBASELINE_OVER_CHANGES (exit 5) and the view is unchanged; the TRUNCATE the refusal prints, run as printed, lets the load serve the source.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_mysql_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate",
        }),
    };
    LoadReBaselineAfterALostLogWaitsForTheTruncatePostgres => {
        matrix: LoadMode,
        id: "re_baseline_after_a_lost_log_waits_for_the_truncate__postgres",
        what: "cdc: a PostgreSQL stream into ClickHouse is baselined again after its slot is dropped, with a key deleted and another updated in between: the load is refused with RIVET_LOAD_REBASELINE_OVER_CHANGES (exit 5) and the view is unchanged; the TRUNCATE the refusal prints, run as printed, lets the load serve the source.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_postgres_re_baseline_after_a_dropped_slot_loads_only_after_the_printed_truncate",
        }),
    };
    LoadReBaselineAfterALostLogWaitsForTheTruncateMssql => {
        matrix: LoadMode,
        id: "re_baseline_after_a_lost_log_waits_for_the_truncate__mssql",
        what: "cdc: a SQL Server stream into ClickHouse is baselined again after its checkpoint and snapshot record are removed, with a key deleted and another updated in between: the load is refused with RIVET_LOAD_REBASELINE_OVER_CHANGES (exit 5) and the view is unchanged; the TRUNCATE the refusal prints, run as printed, lets the load serve the source.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_sql_server_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate",
        }),
    };
    LoadDeleteIsATombstoneInTheView => {
        matrix: LoadMode,
        id: "delete_is_a_tombstone_in_the_view",
        what: "cdc: a MongoDB delete is a row with `__is_deleted` true in the BigQuery and Snowflake views, and the updated document stays live.",
        codes: &[],
        body: Body::External(External {
            file: "tests/oracle_fixture_matrix.rs",
            test: "warehouse_cell_mongo_cdc_delete_flag",
        }),
    };
    LoadLedgerRecordsTheRunsALoadConsumed => {
        matrix: LoadMode,
        id: "ledger_records_the_runs_a_load_consumed",
        what: "incremental and cdc: a successful load records its extraction runs as loaded for its target table and for no other table.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/load_journal_store.rs",
            test: "store_load_records_run_and_marks_source_runs",
        }),
    };
    LoadFailedLoadStaysRetryable => {
        matrix: LoadMode,
        id: "failed_load_stays_retryable",
        what: "incremental and cdc: a failed load is recorded with the runs it tried and marks none of them loaded; a later success marks them.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/load_journal_store.rs",
            test: "failed_load_leaves_its_source_runs_retryable",
        }),
    };
    LoadInitialSnapshotBackfillMysql => {
        matrix: LoadMode,
        id: "initial_snapshot_backfill__mysql",
        what: "cdc: `initial: snapshot` of a MySQL table with rows from before the stream, then an insert, an update and a delete: the BigQuery view, and the Snowflake base after `rivet compact`, hold as many live rows as the source, one tombstone, and a backfilled row no change touched; the staged files are gone.",
        codes: &[],
        body: Body::External(External {
            file: "tests/oracle_fixture_matrix.rs",
            test: "warehouse_cell_cdc_backfill_snapshot_mysql",
        }),
    };
    LoadInitialSnapshotBackfillPostgres => {
        matrix: LoadMode,
        id: "initial_snapshot_backfill__postgres",
        what: "cdc: `initial: snapshot` of a PostgreSQL table with rows from before the stream, then an insert, an update and a delete: the BigQuery view holds as many live rows as the source, one tombstone, and a backfilled row no change touched; the staged files are gone.",
        codes: &[],
        body: Body::External(External {
            file: "tests/oracle_fixture_matrix.rs",
            test: "warehouse_cell_cdc_backfill_snapshot_pg",
        }),
    };
    LoadInitialSnapshotBackfillMongo => {
        matrix: LoadMode,
        id: "initial_snapshot_backfill__mongo",
        what: "cdc: `initial: snapshot` of a MongoDB table with rows from before the stream, then an insert, an update and a delete: the BigQuery view holds as many live rows as the source, one tombstone, and a backfilled row no change touched; the staged files are gone.",
        codes: &[],
        body: Body::External(External {
            file: "tests/oracle_fixture_matrix.rs",
            test: "warehouse_cell_cdc_backfill_snapshot_mongo",
        }),
    };
    LoadCompletedSnapshotIsNotTakenAgain => {
        matrix: LoadMode,
        id: "completed_snapshot_is_not_taken_again",
        what: "cdc: when every table's snapshot is recorded as done, the snapshot plan is empty and keeps the evidence a resume needs.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/cdc_job.rs",
            test: "snapshot_plan_all_done_snapshots_nothing_but_keeps_resume_evidence",
        }),
    };
    LoadMultiplexTablesOnePlanPerTable => {
        matrix: LoadMode,
        id: "multiplex_tables_one_plan_per_table",
        what: "cdc: a `tables:` export builds one load plan per table, each with its own warehouse table and its own staged prefix.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/plan.rs",
            test: "build_plans_fans_a_multiplex_tables_export_out_to_one_plan_per_table",
        }),
    };
    LoadFullOverwritesItsOwnTableOnly => {
        matrix: LoadMode,
        id: "full_overwrites_its_own_table_only",
        what: "full: a load creates an absent table and overwrites one a rivet load wrote; a table with another clustering, one with no record of a rivet load, and a view are refused with nothing written.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_full_load_overwrites_its_own_table_and_refuses_the_rest",
        }),
    };
    LoadFullTableBecomesTheChangelogIncremental => {
        matrix: LoadMode,
        id: "full_table_becomes_the_changelog__incremental",
        what: "incremental: the first append over a table a full load wrote adopts it as `<table>__changes`, then appends and creates the view.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_full_load_table_becomes_the_changelog_before_the_first_append",
        }),
    };
    LoadFullTableBecomesTheChangelogCdc => {
        matrix: LoadMode,
        id: "full_table_becomes_the_changelog__cdc",
        what: "cdc: the first append over a table a full load wrote adopts it before it appends.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_full_load_table_is_adopted_on_the_cdc_path_too",
        }),
    };
    LoadCleanupSourceEndToEndFull => {
        matrix: LoadMode,
        id: "cleanup_source_end_to_end__full",
        what: "full: a MySQL table loaded into BigQuery and Snowflake with `cleanup_source: true` equals the source in rows, distinct ids, NULL counts and types, and the staged files are gone; the values are compared on BigQuery.",
        codes: &[],
        body: Body::External(External {
            file: "tests/oracle_fixture_matrix.rs",
            test: "warehouse_cell_smoke_batch_mysql",
        }),
    };
    LoadCleanupSourceEndToEndIncremental => {
        matrix: LoadMode,
        id: "cleanup_source_end_to_end__incremental",
        what: "incremental: two MySQL runs into BigQuery with `cleanup_source: true`: the view holds every row once at its newest cursor with no tombstone, and the staged files are gone.",
        codes: &[],
        body: Body::External(External {
            file: "tests/oracle_fixture_matrix.rs",
            test: "warehouse_cell_incremental_dedup_mysql",
        }),
    };
    LoadLoadIsTypedFromItsOwnRun => {
        matrix: LoadMode,
        id: "load_is_typed_from_its_own_run",
        what: "full: on a state database shared by two configs whose exports have one name, the load of the MySQL export has the columns of its own run, not those of the PostgreSQL export that wrote the name last.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec_pin.rs",
            test: "a_load_is_typed_from_its_own_run_not_from_the_last_writer_of_its_name",
        }),
    };
    LoadEachRunKeepsItsOwnSpec => {
        matrix: LoadMode,
        id: "each_run_keeps_its_own_spec",
        what: "Every mode: the state keeps the columns and key of each run, while the row by export name follows the last writer.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/load_spec_store.rs",
            test: "each_run_keeps_its_own_spec_while_the_by_name_row_follows_the_last_writer",
        }),
    };
    LoadRunSpecBorrowsOnlyTheInitKey => {
        matrix: LoadMode,
        id: "run_spec_borrows_only_the_init_key",
        what: "Every mode: a run that recorded no key takes the key `init` recorded, and never a key another run wrote.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/load_spec_store.rs",
            test: "the_run_spec_borrows_an_init_recorded_key_but_never_another_runs",
        }),
    };
    LoadPerTableLoadOverride => {
        matrix: LoadMode,
        id: "per_table_load_override",
        what: "cdc: a `tables:` export takes a `load: tables:` block per table over the export's and the top-level one: partition, key and clustering.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/plan.rs",
            test: "a_multiplex_export_takes_per_table_load_overrides",
        }),
    };
    LoadOneLoadPerTableAtATime => {
        matrix: LoadMode,
        id: "one_load_per_table_at_a_time",
        what: "Every mode: the load lease of a warehouse table (SQLite state) is refused to a second holder until the first drops it; another table's lease is free.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-state/src/state/load_lease.rs",
            test: "a_second_load_of_the_same_table_waits_for_the_first_to_release",
        }),
    };
    LoadByNamePlanDefersItsKeyFit => {
        matrix: LoadMode,
        id: "by_name_plan_defers_its_key_fit",
        what: "incremental: a plan built from the spec by export name may name a key that spec lacks, and `check_spec_fit` then refuses it; a column named like a rivet meta column is refused in a cdc load and allowed in a full one.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/plan.rs",
            test: "a_by_name_plan_defers_its_key_fit_to_the_pin_and_still_owes_it",
        }),
    };
    LoadInitRunLoadCompactPostgres => {
        matrix: LoadMode,
        id: "init_run_load_compact__postgres",
        what: "incremental: the config `rivet init --mode incremental` writes for a PostgreSQL table drives run, load and compact into BigQuery: the first pass is a base table, compact merges the next delta one row per key, and after `state reset` the base keeps the rows the source no longer holds.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_init_delta.rs",
            test: "a_generated_config_drives_run_load_compact_into_the_warehouse_postgres",
        }),
    };
    LoadInitRunLoadCompactMysql => {
        matrix: LoadMode,
        id: "init_run_load_compact__mysql",
        what: "incremental: the config `rivet init --mode incremental` writes for a MySQL table drives run, load and compact into BigQuery: the first pass is a base table, compact merges the next delta one row per key, and after `state reset` the base keeps the rows the source no longer holds.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_init_delta.rs",
            test: "a_generated_config_drives_run_load_compact_into_the_warehouse_mysql",
        }),
    };
    LoadInitRunLoadCompactMssql => {
        matrix: LoadMode,
        id: "init_run_load_compact__mssql",
        what: "incremental: the config `rivet init --mode incremental` writes for a SQL Server table drives run, load and compact into BigQuery: the first pass is a base table, compact merges the next delta one row per key, and after `state reset` the base keeps the rows the source no longer holds.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_init_delta.rs",
            test: "a_generated_config_drives_run_load_compact_into_the_warehouse_mssql",
        }),
    };
    LoadBaseAndBufferCycleMysql => {
        matrix: LoadMode,
        id: "base_and_buffer_cycle__mysql",
        what: "cdc: under `backfill: auto` into BigQuery the baseline is a physical table with the flag as data, changes wait in `<table>__changes`, and compact merges them, keeps a delete as a flag, drops the buffer and is then a no-op.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_compact.rs",
            test: "base_and_buffer_cycle_run_load_compact_keeps_deletes_as_flags",
        }),
    };
    LoadWholeTablePassByModeAndLayout => {
        matrix: LoadMode,
        id: "whole_table_pass_by_mode_and_layout",
        what: "Every mode: which run is a whole-table pass: a full load, and a full leg of a cdc stream under the base-and-buffer layout; a cdc leg, a full leg under the view layout and an incremental run are not.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_whole_table_pass_is_a_full_load_or_a_base_and_buffer_baseline_leg",
        }),
    };
    LoadEmptyFullRunReachesTheWarehouse => {
        matrix: LoadMode,
        id: "empty_full_run_reaches_the_warehouse",
        what: "full: a run with no rows still reaches the warehouse write, with no files.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "an_empty_full_run_reaches_the_warehouse_write",
        }),
    };
    LoadTableEmptyAtBaselineTakesItsFirstChangesMysql => {
        matrix: LoadMode,
        id: "table_empty_at_baseline_takes_its_first_changes__mysql",
        what: "cdc: a MySQL table with no rows at the baseline is an empty base in BigQuery, and its first insert, update and delete reach it through run, load and compact; when a sibling's base is dropped by hand, compact names that table, merges the other and exits 5.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_multi_table_cycle.rs",
            test: "a_table_empty_at_baseline_takes_its_first_changes_mysql",
        }),
    };
    LoadTableEmptyAtBaselineTakesItsFirstChangesPostgres => {
        matrix: LoadMode,
        id: "table_empty_at_baseline_takes_its_first_changes__postgres",
        what: "cdc: a PostgreSQL table with no rows at the baseline is an empty base in BigQuery, and its first insert, update and delete reach it through run, load and compact; when a sibling's base is dropped by hand, compact names that table, merges the other and exits 5.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_multi_table_cycle.rs",
            test: "a_table_empty_at_baseline_takes_its_first_changes_postgres",
        }),
    };
    LoadTableEmptyAtBaselineCompactsAsANoOp => {
        matrix: LoadMode,
        id: "table_empty_at_baseline_compacts_as_a_no_op",
        what: "cdc: the load of an empty MySQL baseline says it created the base empty, compact then exits 0 with nothing to merge, and a second load does not write the base again.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_compact.rs",
            test: "a_table_empty_at_baseline_gets_an_empty_base_and_compact_says_the_no_op",
        }),
    };
    LoadMissingBaseOfAnEmptyBaselineIsBuilt => {
        matrix: LoadMode,
        id: "missing_base_of_an_empty_baseline_is_built",
        what: "cdc: a state of rivet 0.31 or older, with the empty baseline recorded as loaded and no base, is healed by the next load, once.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_base_an_empty_baseline_never_built_is_built_by_the_next_load",
        }),
    };
    LoadMissingBaseThatMayHaveHeldRowsIsNotBuilt => {
        matrix: LoadMode,
        id: "missing_base_that_may_have_held_rows_is_not_built",
        what: "cdc: a missing base is not built empty when a compaction merged rows, two baselines ran, the baseline had rows, no baseline is recorded, or the layout is a view.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_missing_base_that_may_have_held_rows_is_never_built_empty",
        }),
    };
    LoadBaselineWithoutTheFlagLandsLivePostgres => {
        matrix: LoadMode,
        id: "baseline_without_the_flag_lands_live__postgres",
        what: "cdc: a PostgreSQL baseline staged with no `__is_deleted` column loads into a Snowflake base with the flag FALSE on every row, never NULL.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_baseline_without_the_flag_lands_live_postgres",
        }),
    };
    LoadBaselineWithoutTheFlagLandsLiveMysql => {
        matrix: LoadMode,
        id: "baseline_without_the_flag_lands_live__mysql",
        what: "cdc: a MySQL baseline staged with no `__is_deleted` column loads into a Snowflake base with the flag FALSE on every row, never NULL.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_baseline_without_the_flag_lands_live_mysql",
        }),
    };
    LoadBaselineWithoutTheFlagLandsLiveMssql => {
        matrix: LoadMode,
        id: "baseline_without_the_flag_lands_live__mssql",
        what: "cdc: a SQL Server baseline staged with no `__is_deleted` column loads into a Snowflake base with the flag FALSE on every row, never NULL.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_baseline_without_the_flag_lands_live_mssql",
        }),
    };
    LoadBaselineWithoutTheFlagLandsLiveMongo => {
        matrix: LoadMode,
        id: "baseline_without_the_flag_lands_live__mongo",
        what: "cdc: a MongoDB baseline staged with no `__is_deleted` column loads into a Snowflake base with the flag FALSE on every row, never NULL.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_baseline_without_the_flag_lands_live_mongo",
        }),
    };
    LoadCompactMergeSqlFlagsAndPrunesBigquery => {
        matrix: LoadMode,
        id: "compact_merge_sql_flags_and_prunes__bigquery",
        what: "cdc: the BigQuery MERGE of `rivet compact` flags a tombstone and never deletes, un-flags a row written again, inserts no unknown deleted key, and bounds the buffer and the base by the same constants.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load-bigquery/src/bigquery/cdc_tests.rs",
            test: "compact_merge_flags_deletes_and_prunes_both_sides_by_constants",
        }),
    };
    LoadCompactCycleSnowflakePostgres => {
        matrix: LoadMode,
        id: "compact_cycle_snowflake__postgres",
        what: "cdc: a PostgreSQL stream compacted into a Snowflake base ends with the live rows of the source and the delete flagged, drops its buffer, and merges a leftover `__changes__merging` again without a change.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_compact_cycle_postgres",
        }),
    };
    LoadCompactCycleSnowflakeMysql => {
        matrix: LoadMode,
        id: "compact_cycle_snowflake__mysql",
        what: "cdc: a MySQL stream compacted into a Snowflake base ends with the live rows of the source and the delete flagged, drops its buffer, and merges a leftover `__changes__merging` again without a change.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_compact_cycle_mysql",
        }),
    };
    LoadCompactCycleSnowflakeMssql => {
        matrix: LoadMode,
        id: "compact_cycle_snowflake__mssql",
        what: "cdc: a SQL Server stream compacted into a Snowflake base ends with the live rows of the source and the delete flagged, drops its buffer, and merges a leftover `__changes__merging` again without a change.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_compact_cycle_mssql",
        }),
    };
    LoadCompactCycleSnowflakeMongo => {
        matrix: LoadMode,
        id: "compact_cycle_snowflake__mongo",
        what: "cdc: a MongoDB stream compacted into a Snowflake base ends with the live rows of the source and the delete flagged, drops its buffer, and merges a leftover `__changes__merging` again without a change.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_compact_cycle_mongo",
        }),
    };
    LoadIncrementalBufferCompactsSnowflakePostgres => {
        matrix: LoadMode,
        id: "incremental_buffer_compacts_snowflake__postgres",
        what: "incremental: a PostgreSQL incremental export into Snowflake: the first cycle is a base table, the next three rows wait in `<table>__changes`, and compact adds them to the base, drops the buffer and is then a no-op.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_incremental_buffer_compacts_into_its_base_postgres",
        }),
    };
    LoadIncrementalBufferCompactsSnowflakeMysql => {
        matrix: LoadMode,
        id: "incremental_buffer_compacts_snowflake__mysql",
        what: "incremental: a MySQL incremental export into Snowflake: the first cycle is a base table, the next three rows wait in `<table>__changes`, and compact adds them to the base, drops the buffer and is then a no-op.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_snowflake_compact.rs",
            test: "snowflake_incremental_buffer_compacts_into_its_base_mysql",
        }),
    };
    LoadWholeTablePassOverABufferedBaseIsRefused => {
        matrix: LoadMode,
        id: "whole_table_pass_over_a_buffered_base_is_refused",
        what: "incremental and cdc: `refuse_stale_buffer` stops a whole-table pass while `<table>__changes` holds rows, or cannot be read, and names both recoveries; an empty or absent buffer and the view layout pass.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_whole_table_pass_over_a_buffered_base_is_refused_until_the_buffer_is_dealt_with",
        }),
    };
    LoadRunAfterThePinnedOneIsRefused => {
        matrix: LoadMode,
        id: "run_after_the_pinned_one_is_refused",
        what: "Every mode: a run that finished after the run the plan was typed from is refused for this cycle, and the refusal names both.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_run_that_finished_after_the_pinned_one_is_refused_this_cycle",
        }),
    };
    LoadAppendSkipsTheRunsAlreadyLoaded => {
        matrix: LoadMode,
        id: "append_skips_the_runs_already_loaded",
        what: "incremental and cdc: `select_runs` leaves out a run the ledger holds as loaded, and with no ledger entries selects every run.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "select_runs_append_modes_filter_loaded_and_load_all_when_stateless",
        }),
    };
    LoadFullReloadsALoadedRun => {
        matrix: LoadMode,
        id: "full_reloads_a_loaded_run",
        what: "full: `select_runs` selects the newest run even when the ledger holds it as loaded, and only that run when the ledger is empty.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "select_runs_full_picks_the_latest_even_when_loaded_and_even_when_stateless",
        }),
    };
    LoadFailedLedgerReadStopsAnAppend => {
        matrix: LoadMode,
        id: "failed_ledger_read_stops_an_append",
        what: "Every mode: a failed read of the ledger is fatal to an incremental and a cdc load and not to a full one.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "a_failed_ledger_read_stops_an_append_but_not_an_overwrite",
        }),
    };
    LoadPartsAreNeverTakenFromTheListing => {
        matrix: LoadMode,
        id: "parts_are_never_taken_from_the_listing",
        what: "Every mode: when no part a manifest names is in the bucket listing, `select_load_keys` selects nothing, never the listing.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/reconcile.rs",
            test: "select_load_keys_never_falls_back_to_the_listing_when_no_declared_part_is_present",
        }),
    };
    LoadTableBesideAChangelogIsRefused => {
        matrix: LoadMode,
        id: "table_beside_a_changelog_is_refused",
        what: "incremental: a `<table>` beside an existing `<table>__changes` is refused, and nothing is renamed or appended.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_table_beside_an_existing_changelog_is_refused_untouched",
        }),
    };
    LoadStagingNameIsReservedInEveryMode => {
        matrix: LoadMode,
        id: "staging_name_is_reserved_in_every_mode",
        what: "Every mode of `LoadMode::ALL`: an export into `<table>__staging` beside an export into `<table>` is refused, in either order.",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/plan.rs",
            test: "reject_duplicate_target_tables_reserves_the_staging_name_in_every_mode",
        }),
    };
    LoadTablesOutsideCdcIsRefused => {
        matrix: LoadMode,
        id: "tables_outside_cdc_is_refused",
        what: "full: `tables:` on a `mode: full` export is refused when the config is read.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/tests/validation.rs",
            test: "tables_outside_cdc_mode_is_rejected",
        }),
    };
    LoadEmptiedSourceEmptiesTheTableBigquery => {
        matrix: LoadMode,
        id: "emptied_source_empties_the_table__bigquery",
        what: "full: a PostgreSQL table loaded into BigQuery, emptied at the source, exported and loaded again: the BigQuery table is empty too.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_init_delta.rs",
            test: "a_full_load_of_an_emptied_source_empties_the_warehouse_table",
        }),
    };
    LoadEmptiedSourceEmptiesTheTableClickhouse => {
        matrix: LoadMode,
        id: "emptied_source_empties_the_table__clickhouse",
        what: "full: a PostgreSQL table loaded into ClickHouse, truncated at the source, exported and loaded again: the ClickHouse table is empty too.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_full_load_of_an_emptied_source_empties_the_clickhouse_table",
        }),
    };
    CliSurfaceLastZeroEveryCommand => {
        matrix: CliSurface,
        id: "last_zero_is_not_an_empty_state",
        what: "Every command with `--last` prints its empty-state text for `--last 1` on a state with no rows and not for `--last 0`, which asks for no rows.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/cli_contract.rs",
            test: "every_command_with_a_last_flag_tells_zero_rows_from_an_empty_state",
        }),
    };
    CliSurfaceUnknownExportMetrics => {
        matrix: CliSurface,
        id: "unknown_export_rejected__metrics",
        what: "`rivet metrics`: the handler refuses an unknown export and names the declared ones, instead of an empty-state answer.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/cli.rs",
            test: "show_metrics_unknown_export_bails_with_known_names",
        }),
    };
    CliSurfaceUnknownExportJournal => {
        matrix: CliSurface,
        id: "unknown_export_rejected__journal",
        what: "`rivet journal`: the handler refuses an unknown export and names the declared ones, instead of an empty-state answer.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/cli.rs",
            test: "show_journal_unknown_export_bails_with_known_names",
        }),
    };
    CliSurfaceUnknownExportEveryCommand => {
        matrix: CliSurface,
        id: "unknown_export_rejected",
        what: "Every command with `--export` refuses a name the config does not define with RIVET_CLI_EXPORT_UNKNOWN and lists the names it knows, before any connect. The handlers of `state files`, `state chunks` and `state progression` are also graded by `cli_unknown_export_loud` of docs/fail-loud-matrix.yaml.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/cli_contract.rs",
            test: "every_command_with_an_export_flag_refuses_an_unknown_name",
        }),
    };
    CliSurfaceZeroRowRequest => {
        matrix: CliSurface,
        id: "zero_row_request_predicate",
        what: "The predicate `is_zero_row_request`: only a limit of 0 is a zero-row request.",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/cli.rs",
            test: "is_zero_row_request_only_for_last_zero",
        }),
    };
    CliSurfaceEmptyLoads => {
        matrix: CliSurface,
        id: "empty_loads_message__state_loads",
        what: "`rivet state loads`: the message of an empty list is absent for `--last 0`, names the `--target` that matched nothing, and says the ledger is empty otherwise.",
        codes: &[],
        body: Body::External(External {
            file: "src/cli/dispatch.rs",
            test: "empty_loads_message_distinguishes_zero_request_and_filter_miss",
        }),
    };
    CliSurfaceStateRuns => {
        matrix: CliSurface,
        id: "missing_config_and_last_zero__state_runs",
        what: "`rivet state runs` refuses a config that is not a file, and says `--last 0` shows no rows by construction.",
        codes: &[],
        body: Body::External(External {
            file: "tests/offline/cli_contract.rs",
            test: "state_runs_refuses_a_missing_config_and_last_zero_tells_the_truth",
        }),
    };
    ContractStaleChunkCheckpoint => {
        matrix: OperatorContract,
        id: "stale_chunk_checkpoint",
        what: "RESULTS 1: a run without the checkpoint beside an unfinished checkpointed run is refused by code, and both named remedies deliver",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused",
            stem: "a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused",
        }),
    };
    ContractRunValidateExit => {
        matrix: OperatorContract,
        id: "run_validate_exit",
        what: "RESULTS 2: `run --validate` over a failed verification exits 3 (RIVET_VALIDATE_FAILED) on every run, as `rivet validate` does on that prefix",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "run_validate_fails_the_run_over_a_failed_validation",
            stem: "run_validate_fails_the_run_over_a_failed_validation",
        }),
    };
    ContractRunValidateUnreadManifest => {
        matrix: OperatorContract,
        id: "run_validate_unread_manifest",
        what: "RESULTS 2: `run --validate` into S3, GCS or Azure that does not return `manifest.json` exits by RIVET_VALIDATE_UNVERIFIED with no `_SUCCESS`, as `rivet validate` does, and passes once the store answers",
        codes: &[codes::VALIDATE_UNVERIFIED],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "run_validate_does_not_pass_over_a_manifest_the_store_withholds",
            stem: "run_validate_does_not_pass_over_a_manifest_the_store_withholds",
        }),
    };
    ContractValidateUnreadRunCopy => {
        matrix: OperatorContract,
        id: "validate_unread_run_copy",
        what: "RESULTS 2: `rivet validate` of an incremental prefix in S3, GCS or Azure that does not return the manifest copy of an earlier run exits by RIVET_VALIDATE_UNVERIFIED and names the copy, after a run without rows and after one with rows, and passes once the store answers",
        codes: &[codes::VALIDATE_UNVERIFIED],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "validate_does_not_pass_over_a_run_copy_the_store_withholds",
            stem: "validate_does_not_pass_over_a_run_copy_the_store_withholds",
        }),
    };
    ContractValidateChangedPart => {
        matrix: OperatorContract,
        id: "validate_changed_part",
        what: "`rivet validate` of a Parquet or CSV part with one bit changed, wherever in the file, exits 3 by RIVET_VERIFY_PART_CHECKSUM_MISMATCH and never crashes, and passes once the file is put back",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "validate_does_not_pass_a_part_whose_bytes_changed",
            stem: "validate_does_not_pass_a_part_whose_bytes_changed",
        }),
    };
    ContractValidatePartWithoutAChecksum => {
        matrix: OperatorContract,
        id: "validate_part_without_a_checksum",
        what: "`rivet validate` over a manifest that records no fingerprint for a part passes and warns by RIVET_VERIFY_CHECKSUM_NOT_RECORDED how many parts were not compared, in text and in JSON; a manifest that records them all gives no warning",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "validate_names_the_parts_without_a_recorded_checksum",
            stem: "validate_names_the_parts_without_a_recorded_checksum",
        }),
    };
    ContractValidateChangedCdcPart => {
        matrix: OperatorContract,
        id: "validate_changed_cdc_part",
        what: "`rivet validate` of a CDC export with one bit changed in the baseline's part or in a change part of an earlier run exits 3 by RIVET_VERIFY_PART_CHECKSUM_MISMATCH, and passes once the file is put back",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "validate_does_not_pass_a_cdc_part_whose_bytes_changed",
            stem: "validate_does_not_pass_a_cdc_part_whose_bytes_changed",
        }),
    };
    ContractMissingSuccessMarker => {
        matrix: OperatorContract,
        id: "missing_success_marker_is_a_delivery",
        what: "an incremental (MongoDB: `resume`) run whose `_SUCCESS` cannot be written exits by RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN and moves its cursor: the next run takes no row again and marks the prefix",
        codes: &[codes::DEST_SUCCESS_MARKER_NOT_WRITTEN],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_missing_success_marker_is_a_delivery",
            stem: "a_missing_success_marker_is_a_delivery",
        }),
    };
    ContractFailedRunIsToldFailed => {
        matrix: OperatorContract,
        id: "failed_run_is_told_failed",
        what: "a run that a failed `--validate`, a resume point the state keeps, or a refused `--resume` ends non-zero sends one failure webhook with its code and counts failed in `--summary-output`; a refused `--resume` is recorded and refused again",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_that_exits_failed_is_told_failed",
            stem: "a_run_that_exits_failed_is_told_failed",
        }),
    };
    ContractCdcMissingSuccessMarker => {
        matrix: OperatorContract,
        id: "cdc_missing_success_marker_is_a_delivery",
        what: "a CDC baseline, then a stream, whose `_SUCCESS` cannot be written exits by RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN: the next run writes the marker and takes neither the table nor the change again",
        codes: &[codes::DEST_SUCCESS_MARKER_NOT_WRITTEN],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_cdc_run_without_its_success_marker_is_a_delivery",
            stem: "a_cdc_run_without_its_success_marker_is_a_delivery",
        }),
    };
    ContractFirstCdcRunKeepsItsAnchor => {
        matrix: OperatorContract,
        id: "first_cdc_run_with_baseline_parts_keeps_its_anchor",
        what: "a first CDC run whose baseline wrote its parts and could not write `manifest.json` keeps its slot or checkpoint and says so: a row deleted before the next run reaches the destination as a delete",
        codes: &[codes::DEST_MANIFEST_NOT_WRITTEN],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor",
            stem: "a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor",
        }),
    };
    ContractRunReconcileFailure => {
        matrix: OperatorContract,
        id: "run_reconcile_failure_is_a_failed_run",
        what: "`run --reconcile` whose count does not match exits 3 and is recorded failed with no `_SUCCESS`: `rivet load` keeps the last good run, and the next run and load deliver the source",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded",
            stem: "a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded",
        }),
    };
    ContractRepairSettlesARunReconcile => {
        matrix: OperatorContract,
        id: "repair_settles_a_failed_run_reconcile",
        what: "`repair --execute` that brings a chunked export to the count its failed `run --reconcile` took makes that run a success with `_SUCCESS`; MongoDB has no range chunks to repair",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "repair_settles_a_failed_run_reconcile",
            stem: "repair_settles_a_failed_run_reconcile",
        }),
    };
    ContractReconcileMismatchRepairedBeside => {
        matrix: OperatorContract,
        id: "reconcile_mismatch_exits_3_and_repair_adds_a_part",
        what: "`rivet reconcile` of a chunk whose source rows went away exits 3 and names the mismatch; `repair --execute` then writes a new part and leaves every delivered part byte for byte; MongoDB has no range chunks to reconcile",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part",
            stem: "a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part",
        }),
    };
    ContractCleanRunReconcilesAndOwesNoRepair => {
        matrix: OperatorContract,
        id: "a_clean_run_reconciles_and_owes_no_repair",
        what: "`rivet reconcile --format json` over an unchanged source reports every chunk as a match, `--output` writes the same report, and `repair` (from its own audit, from `--report`, as JSON and with `--execute`) plans nothing and leaves every delivered file as it was; MongoDB has no range chunks to reconcile",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_reconcile_repair.rs",
            body: "a_clean_run_reconciles_and_owes_no_repair",
            stem: "a_clean_run_reconciles_and_owes_no_repair",
        }),
    };
    ContractResumeWithNothingInProgress => {
        matrix: OperatorContract,
        id: "resume_with_nothing_in_progress_code",
        what: "`--resume` of a checkpointed range-chunked export with no run in progress is refused (`RIVET_CLI_OPTION_UNSUPPORTED`, exit 1) and names the plain run, which delivers every row; after that run `--resume` is refused as already complete (`RIVET_DEST_ALREADY_COMPLETE`, exit 5); MongoDB has no range chunks",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "resume_with_nothing_in_progress_is_refused",
            stem: "resume_with_nothing_in_progress_is_refused",
        }),
    };
    ContractRepairOwedUntilListed => {
        matrix: OperatorContract,
        id: "repair_owed_until_listed",
        what: "a `repair --execute` that cannot update `manifest.json` leaves its chunk owed: `reconcile` still flags it and the repair run again lists what the source holds; MongoDB has no range chunks to repair",
        codes: &[codes::DEST_CONTROL_ARTIFACT_INVALID],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_repair_the_manifest_does_not_name_is_still_owed",
            stem: "a_repair_the_manifest_does_not_name_is_still_owed",
        }),
    };
    ContractRepairRecorded => {
        matrix: OperatorContract,
        id: "repair_recorded_as_it_ended",
        what: "`rivet metrics` holds one row per `repair --execute`, in the mode `repair`, that says how it ended: refused, killed (closed as interrupted by the next repair) and good; MongoDB has no range chunks to repair",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_repair_is_recorded_as_it_ended",
            stem: "a_repair_is_recorded_as_it_ended",
        }),
    };
    ContractRepairFailedChunk => {
        matrix: OperatorContract,
        id: "repair_failed_chunk",
        what: "`repair --execute` whose chunk failed ends with that chunk's error, alone or beside a chunk it repaired: the report names both, `reconcile` still flags the failed one, and the repair run again brings the listed parts to the source; MongoDB has no range chunks to repair",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_repair_with_a_failed_chunk_is_a_failure",
            stem: "a_repair_with_a_failed_chunk_is_a_failure",
        }),
    };
    ContractQualityContinued => {
        matrix: OperatorContract,
        id: "quality_continued",
        what: "a run stopped part-way and continued with `--resume` grades `quality:` on every part, the stopped run's too: a repeated value and a NULL in them fail it (exit 3, no `_SUCCESS`), clean data passes, and CSV parts, where empty and NULL look alike, stop it; MongoDB's two columns cannot be NULL or repeat",
        codes: &[codes::RUN_QUALITY_UNVERIFIED],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_continued_run_is_graded_on_every_part",
            stem: "a_continued_run_is_graded_on_every_part",
        }),
    };
    ContractQualityUnderSplit => {
        matrix: OperatorContract,
        id: "quality_under_split",
        what: "`apply --pool --split` grades `quality:` over the whole export: `row_count_min` of the whole passes, and a value repeated in two units fails the run and leaves no `_SUCCESS`, also under `--resume`",
        codes: &[],
        needs: &[Capability::RangeSplit],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_split_export_is_graded_as_one",
            stem: "a_split_export_is_graded_as_one",
        }),
    };
    ContractCdcBaselineUnderReconcile => {
        matrix: OperatorContract,
        id: "cdc_baseline_under_reconcile",
        what: "`run --reconcile` on a CDC stream does not count the baseline: a row deleted while the first run reads the table fails neither that run nor the next, and the stream delivers the delete",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_cdc_baseline_under_reconcile_is_not_counted",
            stem: "a_cdc_baseline_under_reconcile_is_not_counted",
        }),
    };
    ContractUnmeetableContentVerify => {
        matrix: OperatorContract,
        id: "unmeetable_content_verify",
        what: "`verify: content` on a destination with no part MD5 is refused by code before extraction on `run --validate` / `--reconcile` and before verification on `rivet validate`; `check` warns; a plain run is unchanged",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "an_unmeetable_content_verify_is_refused_before_the_run",
            stem: "an_unmeetable_content_verify_is_refused_before_the_run",
        }),
    };
    ContractUnmeetableContentVerifyBaseline => {
        matrix: OperatorContract,
        id: "unmeetable_content_verify_baseline",
        what: "the same for a CDC stream whose first snapshot is pending: refused before the stream anchors, and delivers once `verify: size` is set",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "an_unmeetable_content_verify_baseline_is_refused_before_the_anchor",
            stem: "an_unmeetable_content_verify_baseline_is_refused_before_the_anchor",
        }),
    };
    ContractRunValidateHoldsTheIncrementalCursor => {
        matrix: OperatorContract,
        id: "run_validate_holds_the_incremental_cursor",
        what: "a run that does not pass `--validate` leaves the incremental cursor (MongoDB: the resume position) where it was, so the next run delivers its window",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "run_validate_failure_holds_the_incremental_cursor",
            stem: "run_validate_failure_holds_the_incremental_cursor",
        }),
    };
    ContractRunValidateHoldsTheKeysetCursor => {
        matrix: OperatorContract,
        id: "run_validate_holds_the_keyset_cursor",
        what: "the same for sequential keyset_incremental",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "run_validate_failure_holds_the_keyset_cursor",
            stem: "run_validate_failure_holds_the_keyset_cursor",
        }),
    };
    ContractRunValidateHoldsTheParallelKeysetCursor => {
        matrix: OperatorContract,
        id: "run_validate_holds_the_parallel_keyset_cursor",
        what: "the same for parallel keyset_incremental",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "run_validate_failure_holds_the_parallel_keyset_cursor",
            stem: "run_validate_failure_holds_the_parallel_keyset_cursor",
        }),
    };
    ContractCursorRunKeepsItsPrefix => {
        matrix: OperatorContract,
        id: "cursor_run_keeps_its_prefix",
        what: "issue 1350: a run that reads past its stored cursor (incremental, keyset_incremental, MongoDB resume) is not told to clear the prefix that holds the rows of its earlier runs",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_past_its_cursor_is_not_told_to_clear_its_prefix",
            stem: "a_run_past_its_cursor_is_not_told_to_clear_its_prefix",
        }),
    };
    ContractCursorRunWarnsOfLateRows => {
        matrix: OperatorContract,
        id: "cursor_run_warns_of_late_rows",
        what: "a run that continues past its stored cursor or key (incremental on an id, keyset_incremental, MongoDB resume) says, as `check` does, that a row which appears late under a lower value is never exported; a whole re-read does not",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_past_its_cursor_warns_of_late_rows",
            stem: "a_run_past_its_cursor_warns_of_late_rows",
        }),
    };
    ContractReadOnlyState => {
        matrix: OperatorContract,
        id: "read_only_state",
        what: "RESULTS 3: a run over a state it cannot write is refused before it exports (RIVET_STATE_NOT_WRITABLE, exit 1), and runs once the state is writable",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable",
            stem: "a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable",
        }),
    };
    ContractCdcRunLedgerRow => {
        matrix: OperatorContract,
        id: "cdc_run_ledger_row",
        what: "RESULTS 3 (HDW-1): a CDC run over a state that refuses its run-status row is refused before it reads its stream (RIVET_STATE_NOT_WRITABLE, exit 1, nothing written), and delivers every change once the state is writable",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused",
            stem: "a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused",
        }),
    };
    ContractCursorWriteFails => {
        matrix: OperatorContract,
        id: "cursor_write_fails",
        what: "RESULTS 3 (the write after the manifest): a run whose cursor write fails delivers its rows once, keeps the stored cursor and exits 1 (RIVET_STATE_CURSOR_NOT_STORED); a `keyset_incremental` run whose resume point the state does not clear exits 1 too (RIVET_STATE_BACKEND_FAILED) and is not continued once it is recorded a success",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0",
            stem: "a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0",
        }),
    };
    ContractFinishedRunIsNotContinued => {
        matrix: OperatorContract,
        id: "finished_run_is_not_continued",
        what: "a resumable run killed after it is recorded a success and before it clears its resume point is not continued: the next run has an id of its own, which `rivet load` has not taken, and delivers the new rows",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_recorded_as_a_success_is_not_continued",
            stem: "a_run_recorded_as_a_success_is_not_continued",
        }),
    };
    ContractCursorColumnCaseCode => {
        matrix: OperatorContract,
        id: "cursor_column_case_code",
        what: "2026-10-14 sweep P6: an incremental `cursor_column` spelled in another case than the column is refused RIVET_CONFIG_CURSOR_COLUMN_CASE (exit 1) twice, on engines whose quoted identifier fails the query as on those where it runs, and `cursor_column: v` delivers",
        codes: &[codes::CONFIG_CURSOR_COLUMN_CASE],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_cursor_column_in_another_case_is_refused_by_code",
            stem: "a_cursor_column_in_another_case_is_refused_by_code",
        }),
    };
    ContractRunLeasePerSource => {
        matrix: OperatorContract,
        id: "run_lease_per_source",
        what: "2026-10-15 gate class B: on one PostgreSQL state, a run of an export name on another source runs beside a live run of that name; a run on the same source is refused RIVET_STATE_RUN_IN_PROGRESS (exit 2, retryable); the live run delivers, then the refused command run again delivers. The lease key is one function for every engine (`run_lease_key`), so one cell that pairs PostgreSQL with MySQL grades it",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "one_export_name_runs_beside_itself_on_another_source_and_is_refused_on_the_same",
        }),
    };
    ContractConcurrentFullRuns => {
        matrix: OperatorContract,
        also: &[Matrix::Sabotage],
        id: "concurrent_full_runs",
        what: "RESULTS 4: a second concurrent `full` run is refused, or the prefix holds each key once",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_second_concurrent_full_run_does_not_double_the_prefix",
            stem: "a_second_concurrent_full_run_does_not_double_the_prefix",
        }),
    };
    ContractFailedBeforeFirstWrite => {
        matrix: OperatorContract,
        id: "failed_before_first_write",
        what: "RESULTS 8: a run that never connected writes nothing over an earlier run's record, twice: before the first export it leaves its failed manifest (the only record there; `validate` exits 1) and the next one leaves that byte for byte; after a complete export it leaves the whole export (`_SUCCESS`, manifest), which `validate` still passes",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_that_never_connected_keeps_the_export_complete",
            stem: "a_run_that_never_connected_keeps_the_export_complete",
        }),
    };
    ContractFailedBeforeFirstWriteS3 => {
        matrix: OperatorContract,
        id: "failed_before_first_write_s3",
        what: "RESULTS 8 on MinIO: the same, read back through the store; the run's `running` marker is gone too",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_run_that_never_connected_keeps_the_export_complete_s3",
        }),
    };
    ContractFailedBeforeFirstWriteGcs => {
        matrix: OperatorContract,
        id: "failed_before_first_write_gcs",
        what: "RESULTS 8 on fake-gcs: the same, read back through the store; the run's `running` marker is gone too",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_run_that_never_connected_keeps_the_export_complete_gcs",
        }),
    };
    ContractFailedBeforeFirstWriteAzure => {
        matrix: OperatorContract,
        id: "failed_before_first_write_azure",
        what: "RESULTS 8 on Azurite: the same, read back through the store; the run's `running` marker is gone too",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_run_that_never_connected_keeps_the_export_complete_azure",
        }),
    };
    ContractFailedAfterAPart => {
        matrix: OperatorContract,
        id: "failed_after_a_part",
        what: "RESULTS 8, the other side: a run that wrote a part and then failed withdraws `_SUCCESS` and leaves a failed manifest naming the part; the complete export's parts stay, and the journal names the unit that failed",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_that_failed_after_a_part_withdraws_the_marker",
            stem: "a_run_that_failed_after_a_part_withdraws_the_marker",
        }),
    };
    ContractSourceLostAfterAFile => {
        matrix: OperatorContract,
        id: "source_lost_after_a_file",
        what: "a checkpointed run whose source is lost for good after its first file ends by the lost connection (RIVET_SOURCE_CONNECT_FAILED, exit 2), not as a retry that would duplicate; `--resume` then delivers every row once",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_run_that_lost_its_source_after_a_file_keeps_the_cause",
            stem: "a_run_that_lost_its_source_after_a_file_keeps_the_cause",
        }),
    };
    ContractFailedRunPartsGo => {
        matrix: OperatorContract,
        id: "failed_run_parts_go",
        what: "the parts of a run that failed, named by its failed manifest, are removed by the next run that reads their rows again, so the files hold each row once",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "the_parts_of_a_failed_run_go_with_the_next_run",
            stem: "the_parts_of_a_failed_run_go_with_the_next_run",
        }),
    };
    ContractTempFilesOfAKilledRun => {
        matrix: OperatorContract,
        id: "temp_files_of_a_killed_run",
        what: "the temp files a run killed while it read left in `TMPDIR` are removed by the next run",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "the_temp_files_of_a_killed_run_go_with_the_next_run",
            stem: "the_temp_files_of_a_killed_run_go_with_the_next_run",
        }),
    };
    ContractResumeFailedBeforeFirstWrite => {
        matrix: OperatorContract,
        id: "resume_failed_before_first_write",
        what: "RESULTS 8 on a resume: a `--resume` that never connected leaves the prefix of the run that failed after its first chunk byte for byte: its parts and the failed manifest that names them",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was",
            stem: "a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was",
        }),
    };
    ContractForcedResumeBeside => {
        matrix: OperatorContract,
        id: "forced_resume_beside",
        what: "RESULTS 12, the refusal's own words: `--resume --force` over a complete prefix runs as a plain run does (the table again, or on MongoDB `resume` the delta past the stored `_id`), the old parts stay byte for byte, and manifest.json names only the new ones",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_forced_resume_over_a_complete_prefix_lands_beside_it",
            stem: "a_forced_resume_over_a_complete_prefix_lands_beside_it",
        }),
    };
    ContractForcedResumeOverAMarker => {
        matrix: OperatorContract,
        id: "forced_resume_over_a_marker",
        what: "docs/cloud-destinations.md, Resume: over a prefix that holds `_SUCCESS`, a `--resume --force` that never connected leaves the marker and manifest byte for byte; one that wrote a part and then failed withdraws the marker and leaves a failed manifest",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_forced_resume_keeps_the_marker_until_it_writes",
            stem: "a_forced_resume_keeps_the_marker_until_it_writes",
        }),
    };
    ContractWaveRetryAfterFailedBeforeFirstWrite => {
        matrix: OperatorContract,
        id: "wave_retry_after_failed_before_first_write",
        what: "RESULTS 8 and `apply --resume`: the wave retry runs again the export whose last run never connected (the marker at its prefix is an earlier run's; the journal says the last run failed)",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_wave_retry_reruns_the_export_whose_last_run_never_connected",
            stem: "a_wave_retry_reruns_the_export_whose_last_run_never_connected",
        }),
    };
    ContractResumeAfterARunOnAnotherHostFailed => {
        matrix: OperatorContract,
        id: "resume_after_a_run_on_another_host_failed",
        what: "`--resume` over a complete prefix is refused as RIVET_DEST_ALREADY_COMPLETE (exit 5) and `apply --resume` skips it when the export's newest failed run read another host: the failed run belongs to that source, not to this one",
        codes: &[codes::DEST_ALREADY_COMPLETE],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_resume_after_a_run_on_another_host_failed_is_refused_as_complete",
            stem: "a_resume_after_a_run_on_another_host_failed_is_refused_as_complete",
        }),
    };
    ContractDeliveryOfAnotherHost => {
        matrix: OperatorContract,
        id: "delivery_of_another_host",
        what: "`validate` calls a delivery lost (RIVET_VERIFY_DELIVERY_ABSENT, exit 3) only when a run of the config's own source recorded it: a run another host made under the same export name is not this source's, while `metrics`, `state files` and `journal` list the runs of both",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "validate_calls_a_delivery_lost_only_for_its_own_source",
            stem: "validate_calls_a_delivery_lost_only_for_its_own_source",
        }),
    };
    ContractResumeForceRemedy => {
        matrix: OperatorContract,
        also: &[Matrix::Sabotage],
        id: "resume_force_remedy",
        what: "RESULTS 12: `--resume` over a complete prefix is refused as RIVET_DEST_ALREADY_COMPLETE (exit 5); `--resume --force` then runs as a plain run does, beside the complete export, as the refusal says, `state reset-chunks` leaves the refusal, and `apply --resume` skips the finished export while `apply --resume --force` runs it",
        codes: &[codes::DEST_ALREADY_COMPLETE],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "resume_force_runs_over_a_complete_prefix",
            stem: "resume_force_runs_over_a_complete_prefix",
        }),
    };
    ContractRunInProgressCode => {
        matrix: OperatorContract,
        also: &[Matrix::Sabotage],
        id: "run_in_progress_code",
        what: "RESULTS 11: a second run beside a live checkpointed run is refused as RIVET_STATE_RUN_IN_PROGRESS (exit 2, retryable), and the refused command run again delivers",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_second_run_beside_a_live_checkpointed_run_is_refused_by_code",
            stem: "a_second_run_beside_a_live_checkpointed_run_is_refused_by_code",
        }),
    };
    ContractCdcRunInProgressCode => {
        matrix: OperatorContract,
        id: "cdc_run_in_progress_code",
        what: "a second run of a `mode: cdc` export while the first holds its stream open (paused at `cdc_after_open`) is refused as RIVET_STATE_RUN_IN_PROGRESS (exit 2, retryable), the first delivers, and the refused command run again delivers",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_second_cdc_run_beside_a_live_one_is_refused_by_code",
            stem: "a_second_cdc_run_beside_a_live_one_is_refused_by_code",
        }),
    };
    ContractCdcHexEnumLabelDelivery => {
        matrix: OperatorContract,
        id: "cdc_hex_enum_label_delivery",
        what: "an ENUM label MySQL writes as a hex literal (a binary-charset label of bytes that are not utf8mb3 text; the digits carry no zero padding) is delivered by a stream, its label read from the binlog table map, and the rig oracle grades the delivered rows against the source. No other engine has an ENUM label read from a catalog rendering: a PostgreSQL enum value arrives as its label text, and SQL Server, Oracle and MongoDB have no ENUM column",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_hex_enum_label_in_a_stream_is_delivered_from_the_table_map_mysql",
        }),
    };
    ContractPlanUnreadableSource => {
        matrix: OperatorContract,
        id: "plan_unreadable_source",
        what: "RESULTS 10: `plan` over a table that does not exist fails as RIVET_SOURCE_TABLE_NOT_FOUND, over a MongoDB collection as RIVET_SOURCE_COLLECTION_NOT_FOUND (exit 1) and seals no artifact",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "plan_refuses_a_table_that_does_not_exist",
            stem: "plan_refuses_a_table_that_does_not_exist",
        }),
    };
    ContractPlanWrongPassword => {
        matrix: OperatorContract,
        id: "plan_wrong_password",
        what: "RESULTS 10 (hand sweep): `plan` with a password the source rejects fails as RIVET_PLAN_SOURCE_UNREADABLE (exit 1) and seals no artifact (MongoDB on the stand has no access control and still refuses credentials it does not hold)",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "plan_refuses_a_password_the_source_rejects",
            stem: "plan_refuses_a_password_the_source_rejects",
        }),
    };
    ContractMongoCdcStandaloneCode => {
        matrix: OperatorContract,
        id: "mongo_cdc_standalone_code",
        what: "2026-10-14 sweep P6: `mode: cdc` over a standalone MongoDB is refused RIVET_SOURCE_CDC_PREREQUISITE (exit 1) twice, naming the standalone, with no raw driver dump",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_cdc_export_on_a_standalone_server_is_refused_by_code_mongo",
        }),
    };
    ContractCheckRefusesWhatRunRefusesMissingCollection => {
        matrix: OperatorContract,
        id: "check_refuses_what_run_refuses_missing_collection",
        what: "`check` and `run` both fail as RIVET_SOURCE_COLLECTION_NOT_FOUND (exit 1) over a MongoDB collection that does not exist (2026-10-14 sweep P6: `run` printed the sentence with no code)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "check_refuses_a_collection_that_does_not_exist_as_run_does_mongo",
        }),
    };
    ContractDroppedSourceTableIsCoded => {
        matrix: OperatorContract,
        id: "dropped_source_table_is_coded",
        what: "2026-10-16 (by hand, the pilot's shape): a run whose source table was dropped after a green run stops as RIVET_SOURCE_TABLE_NOT_FOUND (exit 1) on that run and the next, naming the export's `table:` and the remedy, while the sibling export of the same config delivers (`1 success · 1 failed`); 0.30.0 and 0.31.0 printed the raw driver error, uncoded on MySQL and PostgreSQL and RIVET_SOURCE_QUERY_FAILED on SQL Server and Oracle, and `check` refused the same table as RIVET_SOURCE_QUERY_FAILED; a dropped MongoDB collection is RIVET_SOURCE_COLLECTION_NOT_FOUND, naming the collection and its own remedy",
        codes: &[codes::SOURCE_COLLECTION_NOT_FOUND, codes::SOURCE_TABLE_NOT_FOUND],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers",
            stem: "a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers",
        }),
    };
    ContractUnusableStateUrl => {
        matrix: OperatorContract,
        id: "unusable_state_url",
        what: "RESULTS 9: a `RIVET_STATE_URL` rivet cannot use is refused (RIVET_STATE_URL_SCHEME_UNSUPPORTED, exit 1); unsetting it runs on SQLite, and the corrected URL runs on PostgreSQL state (the postgres cell, which has the state server)",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "an_unusable_state_url_is_refused_and_each_remedy_runs",
            stem: "an_unusable_state_url_is_refused_and_each_remedy_runs",
        }),
    };
    ContractCorruptCheckpointCode => {
        matrix: OperatorContract,
        also: &[Matrix::Sabotage],
        id: "corrupt_checkpoint_code",
        what: "RESULTS 13: a corrupt CDC checkpoint is refused as RIVET_SOURCE_CDC_CHECKPOINT_INVALID (exit 5); restoring the file or the re-baseline delivers the source, and deleting the file alone is refused again under the same code (PostgreSQL: it runs, the slot is the anchor)",
        codes: &[codes::SOURCE_CDC_CHECKPOINT_INVALID],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_corrupt_cdc_checkpoint_is_refused_by_code",
            stem: "a_corrupt_cdc_checkpoint_is_refused_by_code",
        }),
    };
    ContractRivetCdcCommandOnAnExportCheckpoint => {
        matrix: OperatorContract,
        id: "rivet_cdc_command_on_an_export_checkpoint",
        what: "`rivet cdc --checkpoint` over the checkpoint a `mode: cdc` export owns is refused as RIVET_SOURCE_CDC_CHECKPOINT_SHARED (exit 5) before it reads or acks a change, the file present or lost; the export's own run then delivers every change",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "rivet_cdc_is_refused_the_checkpoint_an_export_owns",
            stem: "rivet_cdc_is_refused_the_checkpoint_an_export_owns",
        }),
    };
    ContractCdcValueUnderATypeNoCatalogBears => {
        matrix: OperatorContract,
        id: "cdc_value_under_a_type_no_catalog_bears",
        what: "a PostgreSQL CDC value written under a type name no catalog type bears now, whose column has since moved to a non-text type, or under a name a boolean domain took afterwards, is refused as RIVET_SOURCE_CDC_CELL_UNSUPPORTED (exit 5) on every run; the checkpoint deleted alone is refused again; the printed remedy (the slot dropped first, the destination's files moved out, the `cdc_snapshot` rows deleted) delivers the source. PostgreSQL only: no other engine's change row carries a type label that could outlive its type",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_value_under_a_domain_its_column_left_is_refused_and_the_printed_remedy_delivers_postgres",
        }),
    };
    ContractCdcValueUnderATypeNoCatalogBearsRebaselinedBeforeTheSlotDrop => {
        matrix: OperatorContract,
        id: "cdc_value_under_a_type_no_catalog_bears_rebaselined_before_the_slot_drop",
        what: "a PostgreSQL CDC re-baseline run before the slot was dropped writes a snapshot and `cdc_snapshot` rows and is refused; the slot dropped after it is refused as RIVET_SOURCE_CDC_LOG_GAP (exit 5); the printed recovery (those files moved out and those rows deleted again) delivers the source. PostgreSQL only, as row `cdc_value_under_a_type_no_catalog_bears` says",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_rebaseline_run_before_the_slot_drop_is_recovered_by_the_printed_text_postgres",
        }),
    };
    ContractCdcValueUnderATypeNoCatalogBearsRemedyIntoAWarehouse => {
        matrix: OperatorContract,
        id: "cdc_value_under_a_type_no_catalog_bears_remedy_into_a_warehouse",
        what: "a PostgreSQL CDC stream loaded into ClickHouse and refused for a value under a type no catalog type bears: the printed remedy followed in order (slot dropped, checkpoint file deleted, destination emptied, `cdc_snapshot` rows deleted, re-run) is refused by the load as RIVET_LOAD_REBASELINE_OVER_CHANGES (exit 5) until the printed `<table>__changes` truncate is done, then the load ends exit 0 with the rows equal to the source. PostgreSQL only, as row `cdc_value_under_a_type_no_catalog_bears` says",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_postgres_unresolved_label_refusal_remedy_loads_after_the_changes_truncate",
        }),
    };
    ContractCdcTruncateCode => {
        matrix: OperatorContract,
        also: &[Matrix::Sabotage],
        id: "cdc_truncate_code",
        what: "a TRUNCATE inside the stream is refused as RIVET_SOURCE_CDC_TRUNCATED (exit 5), and the re-baseline delivers the source; SQL Server refuses the TRUNCATE of a captured table itself (Msg 4711), so the stream goes on and delivers",
        codes: &[codes::SOURCE_CDC_TRUNCATED],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_cdc_truncate_is_refused_by_code",
            stem: "a_cdc_truncate_is_refused_by_code",
        }),
    };
    ContractCdcTableReplacedCode => {
        matrix: OperatorContract,
        id: "cdc_table_replaced_code",
        what: "another table under a captured name (swapped in by a rename, or created after the old one was dropped) is refused as RIVET_SOURCE_CDC_TRUNCATED (exit 5), and the re-baseline delivers the source; SQL Server's capture instance follows the renamed table, so the stream is refused as RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH (exit 1) and reads nothing",
        codes: &[codes::CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_replaced_cdc_table_is_refused_by_code",
            stem: "a_replaced_cdc_table_is_refused_by_code",
        }),
    };
    ContractCdcCopySwappedInAccepted => {
        matrix: OperatorContract,
        id: "cdc_copy_swapped_in_accepted",
        what: "a copy with the same rows swapped in under a captured name (a schema-change tool) is refused as RIVET_SOURCE_CDC_TRUNCATED (exit 5) until `rivet state accept` keeps the stream; then the changes made after the swap are delivered. PostgreSQL only: MySQL reads the cut-over of gh-ost and pt-osc on (row `cdc_mysql_the_cut_over_of_gh_ost_and_pt_osc_leaves_the_stream_running`), and on Oracle and MongoDB the log names the old changes by the name of today or ends the stream, so only the re-baseline is offered",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_copy_swapped_in_for_a_cdc_table_is_read_on_after_state_accept",
        }),
    };
    ContractCdcReplacedColumnCode => {
        matrix: OperatorContract,
        also: &[Matrix::Sabotage],
        id: "cdc_replaced_column_code",
        what: "a column dropped and another added after a change was written never takes the change's value: PostgreSQL and MySQL refuse as RIVET_SOURCE_CDC_UNDECODABLE (exit 5) until the old column is put back, which delivers each value under the name it was written by; SQL Server refuses a capture instance without the new column, Oracle a change older than the DDL, and MongoDB carries the field in the `document` column under its own name",
        codes: &[codes::SOURCE_CDC_UNDECODABLE],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_cdc_column_replaced_after_the_write_never_takes_its_value",
            stem: "a_cdc_column_replaced_after_the_write_never_takes_its_value",
        }),
    };
    ContractLogGoneBeforeTheFirstChangesRun => {
        matrix: OperatorContract,
        id: "log_gone_before_the_first_changes_run",
        what: "RESULTS 6, 17: retained changes removed past a checkpoint no changes run has advanced are refused as RIVET_SOURCE_CDC_LOG_GAP (exit 5)",
        codes: &[],
        needs: &[],
        gaps: &[
            (SourceType::Oracle, "no cell loses the redo itself: the image ships no rman, and removing the archived logs by hand inside a throwaway container was never run; closes with an image that has rman, or a person running that step once. Seen 2026-10-08: such a container is ready in 26 s, the anchor run and one changes run exit 0, and three log switches leave 4 archived logs. The forged-position twin is oracle_cdc_log_gone_before_the_first_changes_run_is_refused"),
        ],
        stands: &[
            (SourceType::Mysql, "live: requires docker compose --profile replica"),
            (SourceType::Mongo, "live+gate-only: docker (a throwaway mongo replica set, `mongosh` in the image)"),
        ],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "retained_changes_removed_before_the_first_changes_run_are_refused_by_code",
            stem: "retained_changes_removed_before_the_first_changes_run_are_refused_by_code",
        }),
    };
    ContractLogGoneAfterAChangesRun => {
        matrix: OperatorContract,
        also: &[Matrix::Sabotage],
        id: "log_gone_after_a_changes_run",
        what: "RESULTS 17: retained changes removed past a checkpoint a changes run advanced are refused as RIVET_SOURCE_CDC_LOG_GAP (exit 5)",
        codes: &[codes::SOURCE_CDC_LOG_GAP],
        needs: &[],
        gaps: &[
            (SourceType::Oracle, "no cell loses the redo itself: the image ships no rman, and removing the archived logs by hand inside a throwaway container was never run; closes with an image that has rman, or a person running that step once. Seen 2026-10-08: such a container is ready in 26 s, the anchor run and one changes run exit 0, and three log switches leave 4 archived logs. The forged-position twin is oracle_cdc_log_gone_before_the_first_changes_run_is_refused"),
        ],
        stands: &[
            (SourceType::Mysql, "live: requires docker compose --profile replica"),
            (SourceType::Mongo, "live+gate-only: docker (a throwaway mongo replica set, `mongosh` in the image)"),
        ],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "retained_changes_removed_after_a_changes_run_are_refused_by_code",
            stem: "retained_changes_removed_after_a_changes_run_are_refused_by_code",
        }),
    };
    ContractRefusedCdcRunLeavesASlot => {
        matrix: OperatorContract,
        id: "refused_cdc_run_leaves_a_slot",
        what: "RESULTS 15: a PostgreSQL CDC run refused for a missing table (RIVET_SOURCE_TABLE_NOT_FOUND) leaves no replication slot, and creating the table then runs",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_refused_cdc_run_on_a_missing_table_leaves_no_slot_postgres",
        }),
    };
    ContractRefusedChangesOnlyCdcRunLeavesASlot => {
        matrix: OperatorContract,
        id: "refused_changes_only_cdc_run_leaves_a_slot",
        what: "the changes-only twin of RESULTS 15 (no baseline leg, so the capture open itself is the first writer): a first run refused for its prerequisite leaves no replication slot (PostgreSQL) and no checkpoint (the others), and the remedy then runs. The prerequisite is a table that does not exist (PostgreSQL, MySQL), a capture instance over part of the columns (SQL Server), a table without all-column logging (Oracle), a standalone server (MongoDB)",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_refused_cdc_run_leaves_no_checkpoint",
            stem: "a_refused_cdc_run_leaves_no_checkpoint",
        }),
    };
    ContractFirstCdcRunRefusedAfterItsAnchor => {
        matrix: OperatorContract,
        id: "first_cdc_run_refused_after_its_anchor",
        what: "RESULTS 16: a first CDC run (initial: snapshot) refused after its anchor was created (a `columns:` override its baseline leg cannot honour) releases what it created: no replication slot (PostgreSQL), no checkpoint file (the others), no captured-tables record; the corrected config then delivers the source",
        codes: &[],
        needs: &[],
        gaps: &[
            (SourceType::Mongo, "no trigger is known: the baseline leg reads each document into one column and a `columns:` override names no column of it, so the file-anchor release is graded by the MySQL, SQL Server and Oracle cells; closes when something refuses the MongoDB baseline leg after its anchor"),
        ],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_first_cdc_run_refused_after_its_anchor_releases_it",
            stem: "a_first_cdc_run_refused_after_its_anchor_releases_it",
        }),
    };
    ContractDoctorCdcPrerequisite => {
        matrix: OperatorContract,
        id: "doctor_cdc_prerequisite",
        what: "`doctor` is not green for a CDC export whose prerequisite the run refuses (wal_level, a replica that does not relog, no capture instance, a standalone, no all-column logging)",
        codes: &[],
        needs: &[],
        stands: &[
            (SourceType::Mysql, "live+gate-only: docker compose --profile replica, with replication wired to mysql-replica-nolog :3310 (the stand does it; CI's E2E job does not)"),
        ],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "doctor_is_not_green_where_the_cdc_run_refuses",
            stem: "doctor_is_not_green_where_the_cdc_run_refuses",
        }),
    };
    ContractCheckDoctorRunRefuseAPartialCdcRowImage => {
        matrix: OperatorContract,
        id: "check_doctor_run_refuse_a_partial_cdc_row_image",
        what: "`check`, `doctor` and `run` refuse a CDC export whose source writes a partial row image, with RIVET_SOURCE_CDC_PREREQUISITE (exit 1) and the same text, before the first write: a server at `binlog_row_image` MINIMAL or NOBLOB (MySQL), a capture instance that does not carry every column of the table (SQL Server), a table without all-column logging (Oracle); one function (SourceType::refuse_unmet_prerequisites) asked by plan_run for check and doctor and by the run before its baseline. PostgreSQL and MongoDB have no such setting: all three accept the stream, and an update of one column delivers the columns it left alone too",
        codes: &[codes::SOURCE_CDC_PREREQUISITE],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/check_override_wire_cdc.rs",
            body: "a_partial_cdc_row_image_is_refused_by_check_doctor_and_run",
            stem: "a_partial_cdc_row_image_is_refused_by_check_doctor_and_run",
        }),
    };
    ContractCheckRefusesWhatTheLoadPlanRefuses => {
        matrix: OperatorContract,
        id: "check_refuses_what_the_load_plan_refuses",
        what: "`rivet check` before any run refuses the `load:` shapes `rivet load` refuses after one, with the same code and the same reason (exit 1), in a `mode: full` and a `mode: cdc` export loading into ClickHouse: a partition on a column whose type the warehouse does not partition by, a partition or `cluster_by` column the export does not deliver, a partition form the warehouse does not have; one planner (`admit_load_shape` over `build_plans_keyed`) asked by both. A shape the load takes passes `check` and loads",
        codes: &[
            codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            codes::LOAD_KEY_COLUMN_INVALID,
        ],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_check_warehouse_target.rs",
            body: "check_refuses_the_load_shapes_the_load_refuses",
            stem: "check_refuses_the_load_shapes_the_load_refuses",
        }),
    };
    ContractCheckDoctorRunRefuseACaptureInstanceThatMissesAColumnByName => {
        matrix: OperatorContract,
        id: "check_doctor_run_refuse_a_capture_instance_that_misses_a_column_by_name",
        what: "a SQL Server capture instance is judged against the table by column NAME: a column added after another was dropped leaves the counts equal and the new column uncaptured, and `check`, `doctor` and `run` refuse it with RIVET_SOURCE_CDC_PREREQUISITE (exit 1) like any partial instance, while a drop alone is accepted. No other engine has a per-table list of captured columns that the table can drift from",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/check_override_wire_cdc.rs",
            test: "a_column_added_after_another_was_dropped_is_refused_by_check_doctor_and_run_mssql",
        }),
    };
    ContractDoctorNamesACaptureInstanceTheCaptureJobHasNotReached => {
        matrix: OperatorContract,
        id: "doctor_names_a_capture_instance_the_capture_job_has_not_reached",
        what: "`rivet doctor` tells three states of a SQL Server capture instance apart, each with its cause and remedy: an instance `cdc.change_tables` holds that the login may read but whose minimum LSN is still NULL names the capture job and `sp_cdc_start_job` after a bounded wait; an instance the login may not read (outside the gating role or without SELECT on a captured column) says `this login cannot read it` at once with the grants to give; a name the catalog does not hold says `cdc.change_tables has no capture instance with this name` at once with the `sp_cdc_enable_table` hint. No other engine has a capture instance",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/check_override_wire_cdc.rs",
            test: "doctor_does_not_call_an_instance_missing_while_the_capture_job_has_not_reached_it_mssql",
        }),
    };
    ContractMongoPageSizeRemedy => {
        matrix: OperatorContract,
        id: "mongo_page_size_remedy",
        what: "RESULTS 14: removing `page_size` after the heterogeneous-`_id` refusal runs the full scan",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "removing_page_size_runs_after_the_heterogeneous_id_refusal_mongo",
        }),
    };
    ContractPreRunVerdictMatrix => {
        matrix: OperatorContract,
        id: "pre_run_verdict_matrix",
        what: "ADR-0040 I3: `check`, `check --strict`, `doctor` and `plan` stop with the code and exit of `run` in every cell of the matrix, and a setting cell provokes its own code",
        codes: &[codes::CONFIG_KEYSET_KEY_UUID_OVERRIDE, codes::CONFIG_GCP_SECRET_UNREADABLE, codes::SOURCE_CDC_TRUNCATED, codes::SOURCE_PROBE_UNREADABLE, codes::PLAN_REJECTED, codes::CONFIG_SETTLE_COLUMN_NOT_TEMPORAL, codes::CONFIG_SOURCE_URL_INVALID, codes::CONFIG_SOURCE_OPTION_UNSUPPORTED, codes::SOURCE_COLUMNS_UNREADABLE, codes::SOURCE_QUERY_FAILED, codes::CONFIG_TLS_CA_INVALID, codes::CONFIG_COLUMN_OVERRIDE_TYPE_INVALID, codes::CONFIG_DESTINATION_SETTING_MISSING, codes::DEST_CREDENTIALS_INVALID, codes::PLAN_PARTITION_TOKEN_UNEXPANDED, codes::SOURCE_CDC_CHECKPOINT_NOT_STORED, codes::RUN_SCHEMA_DRIFT, codes::STATE_RECORD_UNREADABLE],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/property_check_equals_run.rs",
            test: "the_live_matrix_agrees",
        }),
    };
    ContractColumnOverrideCaseCode => {
        matrix: OperatorContract,
        id: "column_override_case_code",
        what: "a `columns:` key spelled in another case than the Oracle column is refused as RIVET_CONFIG_COLUMN_OVERRIDE_CASE",
        codes: &[codes::CONFIG_COLUMN_OVERRIDE_CASE],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "check_refuses_a_column_override_key_in_the_wrong_case",
        }),
    };
    ContractUnsafeMappingCode => {
        matrix: OperatorContract,
        id: "unsafe_mapping_code",
        what: "an Oracle object or collection column is refused as RIVET_TYPE_UNSAFE_MAPPING, and each remedy the text names delivers",
        codes: &[codes::TYPE_UNSAFE_MAPPING],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "an_object_or_collection_column_refusal_names_remedies_that_deliver",
        }),
    };
    ContractUnaliasedRowidCode => {
        matrix: OperatorContract,
        id: "unaliased_rowid_code",
        what: "an Oracle `query:` that selects ROWID with no alias is refused as RIVET_SOURCE_QUERY_COLUMN_UNREFERENCEABLE, and the alias the text names delivers",
        codes: &[codes::SOURCE_QUERY_COLUMN_UNREFERENCEABLE],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "an_unaliased_rowid_is_refused_with_the_alias_fix",
        }),
    };
    ContractCdcLobColumnCode => {
        matrix: OperatorContract,
        id: "cdc_lob_column_code",
        what: "an Oracle change stream over a table with a LOB column is refused as RIVET_SOURCE_CDC_TABLE_UNSUPPORTED, naming the column",
        codes: &[codes::SOURCE_CDC_TABLE_UNSUPPORTED],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_a_lob_column_is_refused_by_name",
        }),
    };
    ContractCdcUndeclaredLoadKeyCode => {
        matrix: OperatorContract,
        id: "cdc_undeclared_load_key_code",
        what: "a MySQL change stream whose `load.pk` names a column the table does not have is refused as RIVET_LOAD_KEY_COLUMN_INVALID and leaves the stored baseline as it was",
        codes: &[codes::LOAD_KEY_COLUMN_INVALID],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc_schema_drift.rs",
            test: "mysql_cdc_a_refused_run_leaves_the_stored_baseline_as_it_found_it",
        }),
    };
    ContractRunMissingBucketS3 => {
        matrix: OperatorContract,
        id: "run_missing_bucket_s3",
        what: "2026-10-14 sweep P6: a run into a bucket that does not exist is refused RIVET_DEST_CONTAINER_NOT_FOUND (exit 1) naming the bucket, not the store's raw NotFound (s3)",
        codes: &[codes::DEST_CONTAINER_NOT_FOUND],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_run_into_a_missing_bucket_is_refused_by_code_s3",
        }),
    };
    ContractRunMissingBucketGcs => {
        matrix: OperatorContract,
        id: "run_missing_bucket_gcs",
        what: "2026-10-14 sweep P6: a run into a bucket that does not exist is refused RIVET_DEST_CONTAINER_NOT_FOUND (exit 1) naming the bucket, not the store's raw NotFound (gcs)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_run_into_a_missing_bucket_is_refused_by_code_gcs",
        }),
    };
    ContractRunMissingBucketAzure => {
        matrix: OperatorContract,
        id: "run_missing_bucket_azure",
        what: "2026-10-14 sweep P6: a run into a bucket that does not exist is refused RIVET_DEST_CONTAINER_NOT_FOUND (exit 1) naming the bucket, not the store's raw NotFound (azure)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_run_into_a_missing_bucket_is_refused_by_code_azure",
        }),
    };
    ContractValidateMissingBucketS3 => {
        matrix: OperatorContract,
        id: "validate_missing_bucket_s3",
        what: "RESULTS 5: `validate` on a bucket that does not exist cannot verify: exit 1, RIVET_VERIFY_MANIFEST_READ_ERROR naming the bucket (s3)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "validate_fails_on_a_missing_bucket_s3",
        }),
    };
    ContractValidateMissingBucketGcs => {
        matrix: OperatorContract,
        id: "validate_missing_bucket_gcs",
        what: "RESULTS 5: `validate` on a bucket that does not exist cannot verify: exit 1, RIVET_VERIFY_MANIFEST_READ_ERROR naming the bucket (gcs)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "validate_fails_on_a_missing_bucket_gcs",
        }),
    };
    ContractValidateMissingBucketAzure => {
        matrix: OperatorContract,
        id: "validate_missing_bucket_azure",
        what: "RESULTS 5: `validate` on a bucket that does not exist cannot verify: exit 1, RIVET_VERIFY_MANIFEST_READ_ERROR naming the bucket (azure)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "validate_fails_on_a_missing_bucket_azure",
        }),
    };
    ContractValidateEmptyPrefixS3 => {
        matrix: OperatorContract,
        id: "validate_empty_prefix_s3",
        what: "the neighbour of RESULTS 5: `validate` on an empty prefix of a bucket that exists is still `legacy_run`, exit 0 (s3)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "validate_reads_an_empty_prefix_of_an_existing_bucket_as_legacy_s3",
        }),
    };
    ContractValidateEmptyPrefixGcs => {
        matrix: OperatorContract,
        id: "validate_empty_prefix_gcs",
        what: "the neighbour of RESULTS 5: `validate` on an empty prefix of a bucket that exists is still `legacy_run`, exit 0 (gcs)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "validate_reads_an_empty_prefix_of_an_existing_bucket_as_legacy_gcs",
        }),
    };
    ContractValidateEmptyPrefixAzure => {
        matrix: OperatorContract,
        id: "validate_empty_prefix_azure",
        what: "the neighbour of RESULTS 5: `validate` on an empty prefix of a bucket that exists is still `legacy_run`, exit 0 (azure)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "validate_reads_an_empty_prefix_of_an_existing_bucket_as_legacy_azure",
        }),
    };
    ContractValidateRecordedDeliveryGoneLocal => {
        matrix: OperatorContract,
        id: "validate_recorded_delivery_gone_local",
        what: "`validate` on a local prefix with no manifest and no `_SUCCESS` where the state records a successful run: exit 3, RIVET_VERIFY_DELIVERY_ABSENT naming the remedy (local)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/offline/validate_recorded_delivery.rs",
            test: "a_prefix_of_a_recorded_delivery_that_holds_nothing_exits_3_by_code",
        }),
    };
    ContractValidateRecordedDeliveryGoneS3 => {
        matrix: OperatorContract,
        id: "validate_recorded_delivery_gone_s3",
        what: "`validate` on a bucket prefix emptied after a real run: exit 3, RIVET_VERIFY_DELIVERY_ABSENT (s3)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "validate_fails_on_a_recorded_delivery_that_is_gone_s3",
        }),
    };
    ContractValidateRecordedDeliveryGoneGcs => {
        matrix: OperatorContract,
        id: "validate_recorded_delivery_gone_gcs",
        what: "`validate` on a bucket prefix emptied after a real run: exit 3, RIVET_VERIFY_DELIVERY_ABSENT (gcs)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "validate_fails_on_a_recorded_delivery_that_is_gone_gcs",
        }),
    };
    ContractValidateRecordedDeliveryGoneAzure => {
        matrix: OperatorContract,
        id: "validate_recorded_delivery_gone_azure",
        what: "`validate` on a bucket prefix emptied after a real run: exit 3, RIVET_VERIFY_DELIVERY_ABSENT (azure)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "validate_fails_on_a_recorded_delivery_that_is_gone_azure",
        }),
    };
    ContractCdcStdoutEmitsEachChangeOnce => {
        matrix: OperatorContract,
        id: "cdc_stdout_emits_each_change_once",
        what: "RESULTS 16: three `rivet cdc --checkpoint` drains to stdout emit each change once",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "cdc_to_stdout_emits_each_change_once",
            stem: "cdc_to_stdout_emits_each_change_once",
        }),
    };
    ContractCdcStdoutRefusesAPartialImage => {
        matrix: OperatorContract,
        id: "cdc_stdout_refuses_a_partial_image",
        what: "`rivet cdc` without `--output` refuses a change whose row image carries fewer values than its column names in its after or its before image (MySQL binlog_row_image MINIMAL/NOBLOB, an MSSQL capture instance with fewer columns than the table, with or without --table) by RIVET_SOURCE_CDC_PREREQUISITE, prints no line for it and leaves the checkpoint short of it, so a repeat is refused the same way. Oracle refuses a table without all-column logging when it opens the stream, so there is no checkpoint either; PostgreSQL and MongoDB print an update of one column as the whole row or document, and PostgreSQL prints a delete by its key",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "cdc_to_stdout_refuses_a_partial_image",
            stem: "cdc_to_stdout_refuses_a_partial_image",
        }),
    };
    ContractCdcFilesRefuseAPartialBeforeImage => {
        matrix: OperatorContract,
        id: "cdc_files_refuse_a_partial_before_image",
        what: "`rivet cdc --output` and `rivet run` with `mode: cdc` refuse an update whose before image carries fewer values than its column names under a whole after image (MySQL binlog_row_image NOBLOB with only a TEXT column changed, MINIMAL with every column set, a MINIMAL primary-key update) by RIVET_SOURCE_CDC_PREREQUISITE, write none of its values and leave the checkpoint short of it, so a repeat is refused the same way; the re-baseline the refusal names delivers the next change whole. MySQL only: a PostgreSQL before image is named by its replica identity's columns or is as wide as the relation, SQL Server delivers an update as its after image and skips the before image, an Oracle image is the whole row (all-column logging is required at open), and a MongoDB image is the fixed pair `_id` and `document`",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "cdc_to_files_refuses_a_partial_before_image_mysql",
        }),
    };
    ContractInitConfigRunsCdcOnAStandby => {
        matrix: OperatorContract,
        id: "init_config_runs_cdc_on_a_standby",
        what: "devbox E2: the config `rivet init --mode cdc` writes against a PostgreSQL standby runs",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "the_config_init_writes_runs_cdc_on_a_standby_postgres",
        }),
    };
    ContractCheckNamesTheStrategyRunUses => {
        matrix: OperatorContract,
        id: "check_names_the_strategy_run_uses",
        what: "RESULTS 20: `check` names the strategy `run` uses for `mode: chunked` with no chunk column",
        codes: &[],
        needs: STRATEGIES,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "check_names_the_strategy_run_uses_for_chunked_with_no_column",
            stem: "check_names_the_strategy_run_uses_for_chunked_with_no_column",
        }),
    };
    ContractStandbyRefusalLeavesNothing => {
        matrix: OperatorContract,
        id: "standby_refusal_leaves_nothing",
        what: "RESULTS 15 (standby twin): a bounded CDC run refused on a PostgreSQL standby leaves no slot, baseline or cdc_snapshot row, and `point at the primary` then runs",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_bounded_cdc_run_refused_on_a_standby_leaves_nothing_and_its_remedy_runs_postgres",
        }),
    };
    ContractRangeChunkingNumber19 => {
        matrix: OperatorContract,
        id: "range_chunking_number_19",
        what: "2026-10-06 finding: range chunking takes an Oracle NUMBER(19) integer primary key, and refuses a key value past the 64-bit range instead of slicing it",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "range_chunking_takes_a_number_19_key_and_refuses_one_past_64_bits_oracle",
        }),
    };
    ContractRuleOnAMissingColumnIsOneVerdict => {
        matrix: OperatorContract,
        id: "rule_on_a_missing_column_is_one_verdict",
        what: "2026-12-25 finding: a `quality` or `row_hash` rule on a column the export does not deliver: `check` and `doctor` said good and `run` refused; `check`, `doctor`, `plan` and `run` now give one refusal",
        codes: &[codes::CONFIG_QUALITY_COLUMN_UNKNOWN, codes::CONFIG_ROW_HASH_INVALID],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_rule_on_a_missing_column_is_refused_by_every_command",
            stem: "a_rule_on_a_missing_column_is_refused_by_every_command",
        }),
    };
    ContractRulesOverAnEmptyTable => {
        matrix: OperatorContract,
        id: "rules_over_an_empty_table_pass",
        what: "2026-12-25 finding: `row_hash` and `quality` over the key of an EMPTY table: `run` refused `row_hash` on PostgreSQL and MySQL, whose readers describe no column of a result with no rows, and `check` passed; every command now passes",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "rules_over_an_empty_table_pass_every_command",
            stem: "rules_over_an_empty_table_pass_every_command",
        }),
    };
    ContractReadTheTableCannotCarryIsOneVerdict => {
        matrix: OperatorContract,
        id: "read_the_table_cannot_carry_is_one_verdict",
        what: "2026-12-25 finding: a NULL `chunk_column`, `chunk_by_days` on an integer, a missing `time_column`, a source column `_rivet_row_hash` and a sparse chunk key: `check` and `doctor` said good and `run` refused; `check`, `doctor`, `plan` and `run` now give one answer",
        codes: &[codes::PLAN_CHUNK_KEY_NULL, codes::PLAN_CHUNK_KEY_SPARSE, codes::CONFIG_META_COLUMN_COLLISION],
        needs: STRATEGIES,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_read_the_table_cannot_carry_is_refused_by_every_command",
            stem: "a_read_the_table_cannot_carry_is_refused_by_every_command",
        }),
    };
    ContractIncrementalReadIsOneVerdict => {
        matrix: OperatorContract,
        id: "incremental_read_is_one_verdict",
        what: "2026-12-25 finding: a `cursor_column` spelled in another case, a `settle.column` the table does not have and, on Oracle, a cursor finer than a microsecond: `check` and `doctor` said good, or gave another code, and `run` refused; `check`, `doctor`, `plan` and `run` now give one answer",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "an_incremental_read_the_table_cannot_carry_is_refused_by_every_command",
            stem: "an_incremental_read_the_table_cannot_carry_is_refused_by_every_command",
        }),
    };
    ContractStreamKeyIsOneVerdict => {
        matrix: OperatorContract,
        id: "stream_key_is_one_verdict",
        what: "2026-12-25 finding: a change stream whose `load.pk` names a column the table does not have: `check` and `doctor` said good and `run` refused; `check`, `doctor` and `run` now give one refusal",
        codes: &[codes::LOAD_KEY_COLUMN_INVALID],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_stream_keyed_by_a_missing_column_is_refused_by_every_command",
            stem: "a_stream_keyed_by_a_missing_column_is_refused_by_every_command",
        }),
    };
    ContractJoinedDecimalLoadsEveryDigit => {
        matrix: OperatorContract,
        id: "joined_decimal_loads_every_digit",
        what: "2026-12-26 finding: `rivet load` made the ClickHouse column of a SQL Server decimal read through a join or an expression without a fraction, so 1.25 became 1 at exit 0; a `query:` export of such columns lands every digit the source holds, in full, incremental and chunked mode",
        codes: &[],
        needs: TIME_WINDOW,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_clickhouse_load.rs",
            body: "a_joined_decimal_loads_into_clickhouse_with_every_digit",
            stem: "a_joined_decimal_loads_into_clickhouse_with_every_digit",
        }),
    };
    ContractDriftIsOneVerdict => {
        matrix: OperatorContract,
        id: "drift_is_one_verdict",
        what: "2026-12-26 finding: `on_schema_drift: fail` over a table with a column added, dropped or retyped since the last run: `check`, `doctor` and `plan` said good and `run` refused after writing its files; over a column list it could not read `run` wrote the rows and said good; `check`, `doctor`, `plan` and `run` now give one refusal before a row is read",
        codes: &[codes::RUN_SCHEMA_DRIFT, codes::STATE_RECORD_UNREADABLE],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_table_changed_since_the_last_run_is_refused_by_every_command",
            stem: "a_table_changed_since_the_last_run_is_refused_by_every_command",
        }),
    };
    ContractPartitionedExportReadsNoDrift => {
        matrix: OperatorContract,
        id: "partitioned_export_reads_no_drift",
        what: "2026-12-26 finding: `partition_by` with `on_schema_drift: fail` over an unchanged table with a decimal column: the first run refused on PostgreSQL and SQL Server; `check`, `plan` and `run` now pass, over a baseline an earlier rivet stored too, and refuse the column retyped at the source",
        codes: &[codes::RUN_SCHEMA_DRIFT],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_schema_drift.rs",
            body: "a_partitioned_export_of_an_unchanged_table_reads_no_drift",
            stem: "a_partitioned_export_of_an_unchanged_table_reads_no_drift",
        }),
    };
    ContractSplitExportReadsNoDrift => {
        matrix: OperatorContract,
        id: "split_export_reads_no_drift",
        what: "2026-12-26 finding: the units of `apply --pool --split` with `on_schema_drift: fail` over an unchanged table with a decimal column, keyset or range: a keyset run refused on PostgreSQL and SQL Server; every run now passes, over a baseline an earlier rivet stored too",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_schema_drift.rs",
            body: "a_split_export_of_an_unchanged_table_reads_no_drift",
            stem: "a_split_export_of_an_unchanged_table_reads_no_drift",
        }),
    };
    ContractSplitExportLoadsItsColumns => {
        matrix: OperatorContract,
        id: "split_export_loads_the_columns_it_delivered",
        what: "2027-01-01 finding: `rivet load` after `apply --pool --split`: an export with no whole run behind it refused every load (RIVET_LOAD_SPEC_MISSING), and a column the source gained since the last whole run was left out with exit 0; into ClickHouse and Iceberg the load now holds the columns the split run delivered",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_refusals.rs",
            body: "a_split_export_loads_the_columns_it_delivered",
            stem: "a_split_export_loads_the_columns_it_delivered",
        }),
    };
    ContractStreamDriftIsOneVerdict => {
        matrix: OperatorContract,
        id: "stream_drift_is_one_verdict",
        what: "2026-12-26 finding: a change stream under `on_schema_drift: fail` whose table gained a column since the last run: `check` and `doctor` said good and `run` refused; over a column list it could not read `run` said good; `check`, `doctor` and `run` now give one refusal",
        codes: &[codes::RUN_SCHEMA_DRIFT, codes::STATE_RECORD_UNREADABLE],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_stream_changed_since_the_last_run_is_refused_by_every_command",
            stem: "a_stream_changed_since_the_last_run_is_refused_by_every_command",
        }),
    };
    ContractDroppedSourceIsOneVerdict => {
        matrix: OperatorContract,
        id: "dropped_source_is_one_verdict",
        what: "2026-12-26 finding: a table dropped after an incremental run that stored a cursor: `run` said RIVET_SOURCE_TABLE_NOT_FOUND and `check`, `doctor` and `plan` RIVET_SOURCE_QUERY_FAILED; over a dropped MongoDB collection `doctor` passed and `plan` said RIVET_PLAN_SOURCE_UNREADABLE; all four now give one refusal",
        codes: &[codes::SOURCE_TABLE_NOT_FOUND, codes::SOURCE_COLLECTION_NOT_FOUND],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_source_dropped_since_the_last_run_is_refused_by_every_command",
            stem: "a_source_dropped_since_the_last_run_is_refused_by_every_command",
        }),
    };
    ContractOverrideKeyCaseIsOneVerdict => {
        matrix: OperatorContract,
        id: "override_key_case_is_one_verdict",
        what: "2026-12-26 finding: a `columns:` key spelled in another case than its column: `run` refused it and `check`, `doctor` and `plan` said good (on Oracle `check` refused and `plan` named another code); all four now give one refusal before a part is written; a key that names no column at all is refused the same way",
        codes: &[codes::CONFIG_COLUMN_OVERRIDE_CASE, codes::CONFIG_COLUMN_OVERRIDE_UNKNOWN],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "an_override_key_in_another_case_is_refused_by_every_command",
            stem: "an_override_key_in_another_case_is_refused_by_every_command",
        }),
    };
    ContractStreamPlaceIsOneVerdict => {
        matrix: OperatorContract,
        id: "stream_place_is_one_verdict",
        what: "2026-12-25 finding: a change stream over a state database it cannot write or over a prefix that holds a batch manifest, and a stream or an export into a bucket that does not exist: `check` said good and `run` refused; every command now gives one refusal, and a store that refuses the credentials is a warning of `check`",
        codes: &[codes::STATE_NOT_WRITABLE, codes::DEST_PREFIX_MODE_MISMATCH, codes::DEST_CONTAINER_NOT_FOUND],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_stream_with_no_place_to_store_is_refused_by_every_command",
            stem: "a_stream_with_no_place_to_store_is_refused_by_every_command",
        }),
    };
    ContractPartitionTokenIsOneVerdict => {
        matrix: OperatorContract,
        id: "partition_token_is_one_verdict",
        what: "2026-12-25 finding: a destination that names `{partition}` without `partition_by:`: `check`, `doctor` and `plan` said good and `run` refused; all four now give one refusal",
        codes: &[codes::PLAN_PARTITION_TOKEN_UNEXPANDED],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_partition_token_without_partition_by_is_refused_by_every_command",
            stem: "a_partition_token_without_partition_by_is_refused_by_every_command",
        }),
    };
    ContractLogRightsAreOneVerdict => {
        matrix: OperatorContract,
        id: "log_rights_are_one_verdict",
        what: "2026-12-25 finding: a login without a right to read the change log (`REPLICATION`; `REPLICATION SLAVE` or `REPLICATION CLIENT`; SELECT on the `cdc` schema or the gating role; LOGMINING, `DBMS_LOGMNR` or the `V_$` views, which an earlier `run` with nothing to mine passed too; `changeStream`): `check` said good and `run` refused; `check`, `doctor` and `run` now give one refusal and pass once the right is granted",
        codes: &[codes::SOURCE_CDC_PREREQUISITE],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_stream_its_login_may_not_read_is_refused_by_every_command",
            stem: "a_stream_its_login_may_not_read_is_refused_by_every_command",
        }),
    };
    ContractFirstStreamIsOneVerdict => {
        matrix: OperatorContract,
        id: "first_stream_is_one_verdict",
        what: "2026-12-25 finding: a PostgreSQL change stream whose first run the server would refuse to start (a table without a replica identity, a publication of the operator's own that lacks the table or an operation, an account that may not publish or read a slot): `check` and `doctor` said good and `run` refused; all three now give one refusal and pass once it is cured. No other engine creates anything on the source when a stream starts",
        codes: &[codes::SOURCE_CDC_PREREQUISITE],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "a_first_stream_postgres_cannot_start_is_refused_by_every_command",
        }),
    };
    ContractGrownStreamIsOneVerdict => {
        matrix: OperatorContract,
        id: "grown_stream_is_one_verdict",
        what: "2026-12-25 finding: a PostgreSQL change stream that grows by a table its account may not add to the publication: `check` and `doctor` said good and `run` refused; all three now give one refusal and pass once the account owns the table. No other engine reads its stream through an object that lists tables and that rivet alters",
        codes: &[codes::SOURCE_CDC_PREREQUISITE],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "a_table_postgres_cannot_add_to_a_stream_is_refused_by_every_command",
        }),
    };
    ContractQueryOverACollectionIsOneVerdict => {
        matrix: OperatorContract,
        id: "query_over_a_collection_is_one_verdict",
        what: "2026-12-25 finding: a MongoDB export with `query:` instead of `table:`: `check`, `doctor` and `plan` said good and `run` refused; all four now give one refusal",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_query_over_a_mongo_collection_is_refused_by_every_command",
        }),
    };
    ContractUrlWithoutADatabaseIsOneVerdict => {
        matrix: OperatorContract,
        id: "url_without_a_database_is_one_verdict",
        what: "2026-12-25 finding: a MySQL URL without a database over a bare `table:` in chunked mode: `check --strict` named a failed type report while `check`, `doctor`, `plan` and `run` named the URL; all five now give one refusal",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_operator_contract.rs",
            test: "a_mysql_url_without_a_database_is_refused_by_every_command_and_by_check_strict",
        }),
    };
    ContractStreamColumnsAreOneVerdict => {
        matrix: OperatorContract,
        id: "stream_columns_are_one_verdict",
        what: "2026-12-25 finding: a change stream with a `row_hash` list naming a missing column, or over a table with a column `_rivet_row_hash` or `__op`: `check` and `doctor` said good and `run` refused, or wrote `_rivet_row_hash` twice in one file; `check`, `doctor` and `run` now give one refusal",
        codes: &[codes::CONFIG_ROW_HASH_INVALID, codes::CONFIG_META_COLUMN_COLLISION, codes::LOAD_RESERVED_COLUMN],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command",
            stem: "a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command",
        }),
    };
    ContractStreamOverAnUnderscoredColumn => {
        matrix: OperatorContract,
        id: "stream_over_an_underscored_column",
        what: "2026-12-25 finding: an Oracle change stream over a table with a lower-case or underscored column was refused (ORA-00911, or RIVET_SOURCE_CDC_UNDECODABLE blaming the supplemental logging) after `check` said good, because LogMiner folds an unquoted name; the stream now delivers",
        codes: &[],
        needs: CDC_COLUMNS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_stream_over_an_underscored_column_is_delivered",
            stem: "a_stream_over_an_underscored_column_is_delivered",
        }),
    };
    ContractDecimalChunkColumnVerdictFollowsTheEstimate => {
        matrix: OperatorContract,
        id: "decimal_chunk_column_verdict_follows_the_estimate",
        what: "2026-10-09 finding: a `mode: chunked` config with a DECIMAL `chunk_column` is refused over 10 rows (chunk_size 4) and over 3: the shape is validated before the small-table escape",
        codes: &[codes::CONFIG_CHUNK_COLUMN_NOT_INTEGER],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_decimal_chunk_column_is_refused_whatever_the_row_estimate",
            stem: "a_decimal_chunk_column_is_refused_whatever_the_row_estimate",
        }),
    };
    ContractKeylessTableVerdictFollowsTheEstimate => {
        matrix: OperatorContract,
        id: "keyless_table_verdict_follows_the_estimate",
        what: "2026-10-09 finding: a `mode: chunked` config with no `chunk_column` over a table with no key is refused over 10 rows (chunk_size 4) and over 3: the shape is validated before the small-table escape",
        codes: &[codes::PLAN_CHUNK_KEY_UNUSABLE],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_operator_contract.rs",
            body: "a_keyless_table_is_refused_whatever_the_row_estimate",
            stem: "a_keyless_table_is_refused_whatever_the_row_estimate",
        }),
    };
    ContractReservedSourceColumnClickhouse => {
        matrix: OperatorContract,
        id: "reserved_source_column_clickhouse",
        what: "2026-10-29 finding: `rivet load` of a delta export whose source column is named like one rivet owns (`__op`, `__pos`, `__seq`, `__is_deleted`) into ClickHouse is refused by RIVET_LOAD_RESERVED_COLUMN on every attempt, after a run that pinned the plan to its spec and before any warehouse statement; the named remedy `mode: full` then delivers the rows; on Oracle the column exists only as a quoted identifier",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_reserved_column.rs",
            body: "reserved_column_is_refused_into_clickhouse",
            stem: "reserved_column_is_refused_into_clickhouse",
        }),
    };
    ContractEqualPartsAllLandClickhouse => {
        matrix: OperatorContract,
        id: "equal_parts_all_land_clickhouse",
        what: "a full export whose rows repeat (a `query:` without the key), loaded into ClickHouse in several equal parts: a server that drops an insert equal to an earlier one of the table, as ClickHouse Cloud and replicated tables do, still ends with every row of every part",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Full)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_missing_part.rs",
            body: "a_full_load_of_equal_parts",
            stem: "a_load_serves_every_row_of_equal_parts",
        }),
    };
    ContractReplicatedDatabaseFull => {
        matrix: OperatorContract,
        id: "replicated_database__full",
        what: "a full export into a ClickHouse database with `ENGINE = Replicated` on two servers: after two loaded rounds both serve every row of the source, and a table there that keeps its rows on one server, as an earlier rivet created it, is replaced by the next load",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Full)],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_replicated_database.rs", body: "a_full_load_into_a_replicated_database", stem: "a_full_load_into_a_replicated_database" }),
    };
    ContractReplicatedDatabaseIncremental => {
        matrix: OperatorContract,
        id: "replicated_database__incremental",
        what: "an incremental export into a ClickHouse database with `ENGINE = Replicated` on two servers: after two loaded rounds both serve every row of the source",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_replicated_database.rs", body: "an_incremental_load_into_a_replicated_database", stem: "an_incremental_load_into_a_replicated_database" }),
    };
    ContractReplicatedDatabaseResume => {
        matrix: OperatorContract,
        id: "replicated_database__resume",
        what: "a MongoDB `resume: true` export into a ClickHouse database with `ENGINE = Replicated` on two servers: after two loaded rounds both serve every row of the source",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_load_replicated_database.rs", test: "a_resume_load_into_a_replicated_database" }),
    };
    ContractReplicatedDatabaseCdc => {
        matrix: OperatorContract,
        id: "replicated_database__cdc",
        what: "a change stream into a ClickHouse database with `ENGINE = Replicated` on two servers: after two loaded rounds both serve every row of the source",
        codes: &[],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_replicated_database.rs", body: "a_stream_load_into_a_replicated_database", stem: "a_stream_load_into_a_replicated_database" }),
    };
    ContractColumnTypeChangedIntoClickhouse => {
        matrix: OperatorContract,
        id: "column_type_changed_into_clickhouse",
        what: "2027-01-01 finding: bytes, UUIDs, times and intervals become text at the source, between two runs of an incremental export that wait for one load into ClickHouse and after a load: RIVET_LOAD_COLUMN_TYPE_CHANGED refuses two loads, exit 5, and writes nothing, and the whole table delivered again under a new prefix reads as the source's text",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_changed_type.rs", body: "columns_turned_text_stop_the_load", stem: "columns_turned_text_stop_a_load_into_clickhouse" }, ExportTarget::ClickHouse),
    };
    ContractColumnTypeChangedIntoBigquery => {
        matrix: OperatorContract,
        id: "column_type_changed_into_bigquery",
        what: "2027-01-01 finding: bytes, UUIDs, times and intervals become text at the source, between two runs of an incremental export that wait for one load into BigQuery and after a load: RIVET_LOAD_COLUMN_TYPE_CHANGED refuses two loads, exit 5, and writes nothing, and the whole table delivered again under a new prefix reads as the source's text",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_changed_type.rs", body: "columns_turned_text_stop_the_load", stem: "columns_turned_text_stop_a_load_into_bigquery" }, ExportTarget::BigQuery),
    };
    ContractStreamColumnTypeChangedIntoBigquery => {
        matrix: OperatorContract,
        id: "stream_column_type_changed_into_bigquery",
        what: "2027-01-01 finding: a change stream declares the bytes it loaded into BigQuery as text: RIVET_LOAD_COLUMN_TYPE_CHANGED refuses two loads, exit 5, and writes nothing, and the whole table delivered again under a new prefix without the declaration holds the source, for the next change too; MongoDB has one document column, which is text under every type it may declare",
        codes: &[],
        needs: COLUMNS_INTO_BIGQUERY,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_changed_type.rs", body: "bytes_declared_text_stop_the_stream_load", stem: "bytes_declared_text_stop_a_stream_load_into_bigquery" }, ExportTarget::BigQuery),
    };
    ContractColumnTypeChangedIntoSnowflake => {
        matrix: OperatorContract,
        id: "column_type_changed_into_snowflake",
        what: "2027-01-01 finding: bytes, UUIDs, times and intervals become text at the source, between two runs of an incremental export that wait for one load into Snowflake and after a load: RIVET_LOAD_COLUMN_TYPE_CHANGED refuses two loads, exit 5, and writes nothing, and the whole table delivered again under a new prefix reads as the source's text",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_changed_type.rs", body: "columns_turned_text_stop_the_load", stem: "columns_turned_text_stop_a_load_into_snowflake" }, ExportTarget::Snowflake),
    };
    ContractStreamColumnTypeChangedIntoSnowflake => {
        matrix: OperatorContract,
        id: "stream_column_type_changed_into_snowflake",
        what: "2027-01-01 finding: a change stream declares the bytes it loaded into Snowflake as text: RIVET_LOAD_COLUMN_TYPE_CHANGED refuses two loads, exit 5, and writes nothing, and the whole table delivered again under a new prefix without the declaration holds the source, for the next change too; MongoDB has one document column, which is text under every type it may declare",
        codes: &[],
        needs: COLUMNS_INTO_SNOWFLAKE,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_changed_type.rs", body: "bytes_declared_text_stop_the_stream_load", stem: "bytes_declared_text_stop_a_stream_load_into_snowflake" }, ExportTarget::Snowflake),
    };
    ContractColumnTypeChangedIntoIceberg => {
        matrix: OperatorContract,
        id: "column_type_changed_into_iceberg",
        what: "2027-01-01 finding: bytes, UUIDs, times and intervals become text at the source, between two runs of an incremental export that wait for one load into an Iceberg table and after a load: RIVET_LOAD_COLUMN_TYPE_CHANGED refuses two loads, exit 5, and writes nothing, and the whole table delivered again under a new prefix reads as the source's text",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_changed_type.rs", body: "columns_turned_text_stop_the_load", stem: "columns_turned_text_stop_a_load_into_iceberg" }, ExportTarget::Iceberg),
    };
    ContractColumnNamedInAnotherCaseIntoIceberg => {
        matrix: OperatorContract,
        id: "column_named_in_another_case_into_iceberg",
        what: "2027-01-01 finding: a source column gets the same name in another letter case between two runs of an incremental export into an Iceberg table, whose readers match names in any case: every row keeps its value under the newest name, after the name is given back and after `rivet compact` too",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_column_case.rs", body: "a_column_named_in_another_case_keeps_its_values", stem: "a_column_named_in_another_case_keeps_its_values_in_iceberg" }, ExportTarget::Iceberg),
    };
    ContractColumnRenamedInTheIcebergTable => {
        matrix: OperatorContract,
        id: "column_renamed_in_the_iceberg_table",
        what: "2027-01-01 finding: another writer renames a column of an Iceberg table an incremental export fills: every row keeps its value under the new name after `rivet compact`, after a load of a source that took the new name too, and once the name is given back; a source that has both names as two columns is refused twice with RIVET_LOAD_ADOPTION_COLUMN_MISMATCH, exit 5, and the whole table delivered again under a new prefix has both",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_column_case.rs", body: "a_column_renamed_in_the_table_keeps_its_values", stem: "a_column_renamed_in_the_table_keeps_its_values_in_iceberg" }, ExportTarget::Iceberg),
    };
    ContractSourceColumnRenamedIntoIceberg => {
        matrix: OperatorContract,
        id: "source_column_renamed_into_iceberg",
        what: "2027-01-01 finding: a source column of an incremental export loaded into an Iceberg table gets a new name: where the server numbers columns (PostgreSQL, SQL Server) two loads are refused with RIVET_LOAD_TARGET_OBJECT_CONFLICT, exit 5, and write nothing; on every engine the whole table delivered again after `rivet state reset` has every value under the new name",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_column_case.rs", body: "a_column_renamed_in_the_source_is_delivered_again", stem: "a_column_renamed_in_the_source_is_delivered_again_in_iceberg" }, ExportTarget::Iceberg),
    };
    ContractStreamColumnTypeChangedIntoIceberg => {
        matrix: OperatorContract,
        id: "stream_column_type_changed_into_iceberg",
        what: "2027-01-01 finding: a change stream declares the bytes it loaded into an Iceberg table as text: RIVET_LOAD_COLUMN_TYPE_CHANGED refuses two loads, exit 5, and writes nothing, and the whole table delivered again under a new prefix without the declaration holds the source, for the next change too; MongoDB has one document column, which is text under every type it may declare",
        codes: &[],
        needs: COLUMNS_INTO_ICEBERG,
        body: Body::LiveInto(LiveBody { file: "tests/live/live_load_changed_type.rs", body: "bytes_declared_text_stop_the_stream_load", stem: "bytes_declared_text_stop_a_stream_load_into_iceberg" }, ExportTarget::Iceberg),
    };
    ContractReservedSourceColumnBigquery => {
        matrix: OperatorContract,
        id: "reserved_source_column_bigquery",
        what: "2026-10-29 finding: `rivet load` of a delta export whose source column is named like one rivet owns (`__op`, `__pos`, `__seq`, `__is_deleted`) into BigQuery is refused by RIVET_LOAD_RESERVED_COLUMN on every attempt, after a run that pinned the plan to its spec and before any warehouse statement; the named remedy `mode: full` then delivers the rows; on Oracle the column exists only as a quoted identifier",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_reserved_column.rs",
            body: "reserved_column_is_refused_into_bigquery",
            stem: "reserved_column_is_refused_into_bigquery",
        }),
    };
    ContractReservedSourceColumnSnowflake => {
        matrix: OperatorContract,
        id: "reserved_source_column_snowflake",
        what: "2026-10-29 finding: `rivet load` of a delta export whose source column is named like one rivet owns (`__op`, `__pos`, `__seq`, `__is_deleted`) into Snowflake is refused by RIVET_LOAD_RESERVED_COLUMN on every attempt, after a run that pinned the plan to its spec and before any warehouse statement; the named remedy `mode: full` then delivers the rows; on Oracle the column exists only as a quoted identifier",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_reserved_column.rs",
            body: "reserved_column_is_refused_into_snowflake",
            stem: "reserved_column_is_refused_into_snowflake",
        }),
    };
    ContractWayOutValidateIncremental => {
        matrix: OperatorContract,
        id: "way_out_validate_incremental",
        what: "`rivet validate` finds a part of an incremental export gone or cut, its manifest gone, or the whole prefix gone: it prints that this export needs a new `destination.prefix` and `rivet state reset`; done as printed, the new prefix holds every row of the source once and `validate` passes",
        codes: &[codes::VALIDATE_FAILED],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_way_out.rs",
            body: "validate_says_how_an_incremental_export_delivers_lost_rows_again",
            stem: "validate_says_how_an_incremental_export_delivers_lost_rows_again",
        }),
    };
    ContractWayOutValidateWindow => {
        matrix: OperatorContract,
        id: "way_out_validate_window",
        what: "`rivet validate` finds a part of a `time_window` export gone after the window moved past its rows: it prints that `days_window` must first reach them; done as printed, the run delivers every row of the source and `validate` passes",
        codes: &[codes::VALIDATE_FAILED],
        needs: TIME_WINDOW,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_way_out.rs",
            body: "validate_says_how_a_window_delivers_lost_rows_again",
            stem: "validate_says_how_a_window_delivers_lost_rows_again",
        }),
    };
    ContractWayOutValidateCdc => {
        matrix: OperatorContract,
        id: "way_out_validate_cdc",
        what: "`rivet validate` finds a part of a change stream gone: it prints that the stream needs a new baseline under a new `destination.prefix`; done as printed, the baseline and the stream hold every row of the source and `validate` passes",
        codes: &[codes::VALIDATE_FAILED],
        needs: CDC,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_way_out.rs",
            body: "validate_says_how_a_stream_delivers_lost_rows_again",
            stem: "validate_says_how_a_stream_delivers_lost_rows_again",
        }),
    };
    ContractWayOutStoreLost => {
        matrix: OperatorContract,
        id: "way_out_store_lost",
        what: "RIVET_DEST_MANIFEST_NOT_WRITTEN: the store goes away after a run that reads one query delivered parts (`mode: full`, with partitions too, and `incremental`): once it is back, `rivet run` again delivers every row of the source once",
        codes: &[codes::DEST_MANIFEST_NOT_WRITTEN],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_way_out.rs",
            body: "a_run_again_delivers_what_a_lost_store_cut_off",
            stem: "a_run_again_delivers_what_a_lost_store_cut_off",
        }),
    };
    ContractWayOutSpillDir => {
        matrix: OperatorContract,
        id: "way_out_spill_dir",
        what: "RIVET_SOURCE_CDC_SPILL_UNWRITABLE: a transaction past the memory cap and a spill directory that cannot be made: the stop names the directory and RIVET_CDC_SPILL_DIR, and a writable one delivers every change",
        codes: &[codes::SOURCE_CDC_SPILL_UNWRITABLE],
        needs: CDC_COLUMNS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_way_out.rs",
            body: "an_unusable_spill_directory_is_named_with_its_variable",
            stem: "an_unusable_spill_directory_is_named_with_its_variable",
        }),
    };
    ContractWayOutCaFileMissing => {
        matrix: OperatorContract,
        id: "way_out_ca_file_missing",
        what: "RIVET_CONFIG_TLS_CA_INVALID: `source.tls.ca_file` names a file that is not there: the run stops before any dial and names the setting (Oracle, which takes no `ca_file`, by RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED), and the source is delivered once the `tls:` block is right",
        codes: &[codes::CONFIG_TLS_CA_INVALID],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_way_out.rs",
            body: "a_ca_file_that_is_not_there_is_named_before_the_dial",
            stem: "a_ca_file_that_is_not_there_is_named_before_the_dial",
        }),
    };
    ContractWayOutStateNotADatabase => {
        matrix: OperatorContract,
        id: "way_out_state_not_a_database",
        what: "RIVET_STATE_FILE_CORRUPT: the SQLite state file is no database: moved aside as the stop says, the next run of an incremental export stops with RIVET_STATE_PROGRESS_LOST, and `rivet state accept` keeps the progress and delivers the rest",
        codes: &[codes::STATE_FILE_CORRUPT],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_way_out.rs",
            body: "a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept",
            stem: "a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept",
        }),
    };
    ContractWayOutMongoView => {
        matrix: OperatorContract,
        id: "way_out_mongo_view",
        what: "MongoDB: RIVET_CONFIG_EXPORT_SOURCE_INVALID for a collection whose name `table:` cannot spell names a view under a plain name, which delivers the collection",
        codes: &[codes::CONFIG_EXPORT_SOURCE_INVALID],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_way_out.rs",
            test: "a_dashed_collection_is_exported_through_a_view",
        }),
    };
    ContractWayOutMongoRename => {
        matrix: OperatorContract,
        id: "way_out_mongo_rename",
        what: "MongoDB stream: RIVET_CONFIG_EXPORT_SOURCE_INVALID for a collection whose name `table:` cannot spell names a rename, after which the stream delivers the baseline and a change",
        codes: &[codes::CONFIG_EXPORT_SOURCE_INVALID],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_way_out.rs",
            test: "a_dashed_collection_is_streamed_after_a_rename",
        }),
    };
    ContractWayOutMongoStreamOverView => {
        matrix: OperatorContract,
        id: "way_out_mongo_stream_over_view",
        what: "MongoDB stream over a view, a time series collection or a `system.` collection, which no change event names: `run`, `check` and `doctor` stop with RIVET_SOURCE_CDC_TABLE_UNRESOLVED (exit 1) where 0.35.0 delivered no change at exit 0; the collection under the view streams, and `mode: full` delivers the view",
        codes: &[codes::SOURCE_CDC_TABLE_UNRESOLVED],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_way_out.rs",
            test: "a_stream_over_a_view_is_refused_before_it_stays_empty",
        }),
    };
    ContractWayOutCdcOffMssql => {
        matrix: OperatorContract,
        id: "way_out_cdc_off_mssql",
        what: "SQL Server: change data capture is off for the whole database: `run`, `check` and `doctor` stop with RIVET_SOURCE_CDC_PREREQUISITE (exit 1), name `sp_cdc_enable_db` and no missing grant, and the two named procedures make the stream deliver",
        codes: &[codes::SOURCE_CDC_PREREQUISITE],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_way_out.rs",
            test: "change_data_capture_off_for_the_database_is_named_as_that",
        }),
    };
    ContractWayOutCdcBfileOracle => {
        matrix: OperatorContract,
        id: "way_out_cdc_bfile_oracle",
        what: "Oracle: RIVET_SOURCE_CDC_TABLE_UNSUPPORTED for a table with a BFILE names a batch export whose `query:` leaves the column out, which delivers the table",
        codes: &[codes::SOURCE_CDC_TABLE_UNSUPPORTED],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_way_out.rs",
            test: "a_stream_over_a_bfile_is_exported_in_batch_without_it",
        }),
    };
    ContractWayOutTooManyPartitions => {
        matrix: OperatorContract,
        id: "way_out_too_many_partitions",
        what: "RIVET_LOAD_WAREHOUSE_REJECTED: ClickHouse refuses a first load over more days than one insert takes: the stop names a coarser `granularity:` for a first load and the user's `max_partitions_per_insert_block` for a table already loaded, and each loads every row",
        codes: &[codes::LOAD_WAREHOUSE_REJECTED],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_way_out.rs",
            test: "a_load_over_too_many_partitions_names_the_coarser_granularity",
        }),
    };
    ContractWayOutNumericCursorPostgres => {
        matrix: OperatorContract,
        id: "way_out_numeric_cursor_postgres",
        what: "PostgreSQL: an incremental cursor of type `numeric` with no precision lands as text: `check` and `load` refuse it with RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT (exit 5), and the named `decimal(20,0)` orders the rows as numbers and loads them",
        codes: &[codes::LOAD_KEY_COLUMN_LANDS_INEXACT],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_load_key_admission.rs",
            test: "a_numeric_cursor_with_no_precision_is_refused",
        }),
    };
    ContractLoadPrimaryKeyLandingFinerThanMicrosecond => {
        matrix: OperatorContract,
        id: "load_primary_key_landing_finer_than_microsecond",
        what: "2026-11-10 finding: an incremental load whose primary-key column is a SQL Server datetime2(7) or an Oracle TIMESTAMP(7..9) declared as `timestamp` (landed at microseconds) (or, on SQL Server, not declared at all) is refused by RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT (exit 5) on every attempt and by `rivet check`, before any warehouse statement; declaring the column `timestamp_ns` and running the export again then keeps both rows that differ below a microsecond. A PostgreSQL or MySQL timestamp holds at most microseconds, so the same key is admitted and the load keeps both rows that differ by one microsecond",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_key_admission.rs",
            body: "a_sub_microsecond_key_is_refused_into_clickhouse",
            stem: "a_sub_microsecond_key_is_refused_into_clickhouse",
        }),
    };
    ContractLoadKeyLandingCheckAgreesWithLoadOnCdc => {
        matrix: OperatorContract,
        id: "load_key_landing_check_agrees_with_load_on_cdc",
        what: "2026-11-18 issue 964: `rivet check` of a CDC export keyed on a column the source declares finer than a microsecond and the export declares as `timestamp` is refused by RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT (exit 5), the code and exit `rivet load` refuses it by, through one shared mode predicate (key_admission::admits_keys); undeclared a SQL Server one lands at microseconds too, and declared `timestamp_ns` both admit it. A PostgreSQL or MySQL timestamp holds at most microseconds and a MongoDB one milliseconds, so their landing loses nothing",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_load_key_admission.rs",
            test: "an_mssql_cdc_sub_microsecond_key_declared_timestamp_check_agrees_with_load_into_clickhouse",
        }),
    };
    ContractLoadKeyLandingOfAQueryExport => {
        matrix: OperatorContract,
        id: "load_key_landing_of_a_query_export",
        what: "2026-11-18 issue 964: a `query:` export whose primary-key column is a SQL Server datetime2(7) or an Oracle TIMESTAMP(7..9) declared as `timestamp` (or, on SQL Server, not declared at all) is refused by RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT (exit 5) by `rivet check` and by the load, the sub-microsecond fact read from the query's own cursor description when the export names no table. A PostgreSQL or MySQL timestamp holds at most microseconds, so the same key is admitted and the load keeps both rows that differ by one microsecond; a MongoDB run refuses `query:` itself (RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED), quoting the query",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_load_key_admission.rs",
            body: "a_sub_microsecond_query_key_is_refused_into_clickhouse",
            stem: "a_sub_microsecond_query_key_is_refused_into_clickhouse",
        }),
    };
    ContractMissingRelationExitsByItsCode => {
        matrix: OperatorContract,
        id: "missing_relation_exits_by_its_code",
        what: "2026-11-04 finding VP-8 (seam stop-class): a source table or collection the source does not hold is refused by its code (RIVET_SOURCE_TABLE_NOT_FOUND, RIVET_SOURCE_COLLECTION_NOT_FOUND) with exit 1 whatever words its name holds; a name with a transient word (login_timeouts, dns_zones, deadlock_log) exited 2 on SQL Server, Oracle and MongoDB because the exit was read from the message text that holds the name, and 1 on PostgreSQL and MySQL; the plain-named neighbours (users, orders_archive) exit 1 everywhere",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_stop_class.rs",
            body: "a_missing_relation_exits_by_its_code_whatever_its_name_holds",
            stem: "a_missing_relation_exits_by_its_code_whatever_its_name_holds",
        }),
    };
    ContractMissingColumnExitsByItsCode => {
        matrix: OperatorContract,
        id: "missing_column_exits_by_its_code",
        what: "2026-11-05 finding D1 of the stop-class verification (VP-8 class): a column the table does not hold fails the read by RIVET_SOURCE_QUERY_FAILED with exit 1 whatever words its name holds, with and without `--strict`, and `check`, `doctor` and `plan` refuse it by that code before the run; the driver numbers that name a missing or forbidden object or column (SQL Server 207/208/229/230, MySQL 1054/1142/1143, ORA-00904/00942/01031) are typed permanent, where a column named login_timeout, dns_cache or deadlock_flag exited 2 on SQL Server, MySQL and Oracle because the exit was read from the words of the message that holds the name; the plain-named neighbours (amount, region_code) exit 1 everywhere. MongoDB refuses `query:` itself by RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED, and quotes the words back",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_stop_class.rs",
            body: "a_missing_column_exits_by_its_code_whatever_its_name_holds",
            stem: "a_missing_column_exits_by_its_code_whatever_its_name_holds",
        }),
    };
    ContractUnknownFunctionNamedForAResolverIsNotRetried => {
        matrix: OperatorContract,
        id: "unknown_function_named_for_a_resolver_is_not_retried",
        what: "2026-12-08 (seam stop-class): a read that fails on a function the catalog does not hold, whose name holds the letters dns (dns_log, addns, dnsrecords), exits 1 with no retry; the retry text arm matched the bare token dns over the whole error chain, so MySQL 1305 and SQL Server 195 were retried with reconnects and exited 2; a PostgreSQL function is a typed permanent verdict already. MongoDB refuses `query:` itself by RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED, and quotes the words back",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_stop_class.rs",
            body: "an_unknown_function_named_for_a_resolver_is_not_retried",
            stem: "an_unknown_function_named_for_a_resolver_is_not_retried",
        }),
    };
    ContractAnErrorQuotingAResolverPhraseIsNotRetried => {
        matrix: OperatorContract,
        id: "an_error_quoting_a_resolver_phrase_is_not_retried",
        what: "2026-12-08 (seam stop-class): a read that fails on a function or a value whose name or text holds a resolver's phrase (no such host, failed to lookup address, name or service not known) exits 1 with no retry; the phrase is read only at the connect seam, never out of a query error's text; SQL Server 245 and MySQL 1305 quoted the phrase and were retried with reconnects when the shared text arm read it. MongoDB refuses `query:` itself by RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED, and quotes the words back",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_stop_class.rs",
            body: "an_error_quoting_a_resolver_phrase_is_not_retried",
            stem: "an_error_quoting_a_resolver_phrase_is_not_retried",
        }),
    };
    ContractAServerRefusalQuotingAResolverPhraseExitsFinal => {
        matrix: OperatorContract,
        id: "a_server_refusal_quoting_a_resolver_phrase_exits_final",
        what: "2026-12-08 (seam stop-class): a server that answers the connect with a refusal whose text quotes a resolver's phrase (a database named no such host) exits 1, no cannot resolve host hint; only a connect that never reached a server is marked unreachable. The phrase is quoted in full only on PostgreSQL, MySQL and SQL Server: the MongoDB driver refuses the database name itself (a space is an illegal character), and the Oracle listener is sent the service name cut at its first space",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_stop_class.rs",
            body: "a_server_refusal_quoting_a_resolver_phrase_exits_final",
            stem: "a_server_refusal_quoting_a_resolver_phrase_exits_final",
        }),
    };
    ContractUnresolvableHostIsRetryable => {
        matrix: OperatorContract,
        id: "unresolvable_host_is_retryable",
        what: "2026-12-08 (seam stop-class): a source host that does not resolve ends the run exit 2 with RIVET_SOURCE_CONNECT_FAILED naming the host; the engine names the cause of the failed connect, HostUnknown, and classify_error reads that cause, never the words of an arbitrary error; SQL Server, MySQL, PostgreSQL and Oracle exited 1 on main for a host that does not resolve, MongoDB exited 2 by its typed DnsResolve",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_stop_class.rs",
            body: "an_unresolvable_source_host_exits_retryable",
            stem: "an_unresolvable_source_host_exits_retryable",
        }),
    };
    ContractSilentServerIsGivenUp => {
        matrix: OperatorContract,
        id: "silent_server_is_given_up",
        what: "a source server that accepts the connection and never speaks is given up within a minute and named as one that gave no answer; 0.34.0 waited for it without end on PostgreSQL, MySQL and Oracle",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_stop_class.rs",
            body: "a_silent_server_is_given_up",
            stem: "a_silent_server_is_given_up",
        }),
    };
    ContractASilentReadEndsOnlyWithItsServer => {
        matrix: OperatorContract,
        id: "a_silent_read_ends_only_with_its_server",
        what: "a read whose server says nothing is waited for as long as the server answers a login on a second connection, and ends exit 2 once two such questions 30 seconds apart stay unanswered; 0.35.0 waited for a lost server without end on PostgreSQL, MySQL and Oracle, and on SQL Server until the statement timeout",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_stop_class.rs",
            body: "a_silent_read_ends_only_with_its_server",
            stem: "a_silent_read_ends_only_with_its_server",
        }),
    };
    ContractADestinationHostThatCannotResolveIsRetryable => {
        matrix: OperatorContract,
        id: "a_destination_host_that_cannot_resolve_is_retryable",
        what: "2026-12-08 (seam stop-class): a ClickHouse load whose `url:` host does not resolve exits 2 and names the host, as it did on main by the word `dns` in the client's text; the HTTP client's connect failure is read at the connect seam (describe_http_error), as is a Secret Manager read and a BigQuery tables.patch (unit cells); the failure carries the code of the surface that dialled (RIVET_LOAD_WAREHOUSE_UNAVAILABLE for ClickHouse and BigQuery, RIVET_CONFIG_GCP_SECRET_UNREADABLE for Secret Manager), never the source's RIVET_SOURCE_CONNECT_FAILED, and a refused port, a failed TLS handshake and a good load keep their exits",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_stop_class.rs",
            test: "a_clickhouse_load_to_an_unresolvable_host_exits_retryable",
        }),
    };
    ContractADestinationConnectThatReachesNoServerKeepsItsExit => {
        matrix: OperatorContract,
        id: "a_destination_connect_that_reaches_no_server_keeps_its_exit",
        what: "2026-12-08 (seam stop-class): a ClickHouse load to a port nothing listens on, to an https port that answers plain HTTP, and a good load exit as they did on main, a refused port under RIVET_LOAD_WAREHOUSE_UNAVAILABLE and a failed TLS handshake under RIVET_LOAD_WAREHOUSE_REJECTED naming `load.ca_file` and no `tls.` key; a server or proxy that answers HTTP 429, 502, 503 or 504 exits 2 under RIVET_LOAD_WAREHOUSE_UNAVAILABLE",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_stop_class.rs",
            test: "a_clickhouse_load_that_reaches_no_server_keeps_its_exit",
        }),
    };
    ContractAStateHostThatCannotResolveIsRetryable => {
        matrix: OperatorContract,
        id: "a_state_host_that_cannot_resolve_is_retryable",
        what: "2026-12-08 (seam stop-class): a PostgreSQL state backend whose host does not resolve exits 2 with RIVET_STATE_BACKEND_FAILED naming the host, as a source host that does not resolve does; the state refusal keeps the verdict of the connect seam instead of coding the text flat (on Linux the resolver's temporary failure exited 2 on main and 1 on the first branch)",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_stop_class.rs",
            test: "an_unresolvable_state_host_exits_as_an_unresolvable_source_host_does",
        }),
    };
    ContractMssqlLockTimeoutExitsRetryable => {
        matrix: OperatorContract,
        id: "mssql_lock_timeout_exits_retryable",
        what: "2026-11-04 finding MT-F-F (seam stop-class): a SQL Server read that waited past `tuning: lock_timeout_s` on a row lock another session holds ends with error 1222 and exits 2 (retryable), as the same wait on MySQL (1205) does; it exited 1 because the stringified SOURCE_QUERY_FAILED text did not name the lock. MySQL 1205 and PostgreSQL 55P03 are typed verdicts the retry classifier reads, covered offline; an Oracle read does not wait on a row lock, and MongoDB has none",
        codes: &[],
        needs: &[],
        body: Body::External(External {
            file: "tests/live/live_stop_class.rs",
            test: "an_mssql_read_blocked_past_its_lock_timeout_exits_retryable",
        }),
    };
    ContractTimeLimitsHoldForEveryStatement => {
        matrix: OperatorContract,
        id: "time_limits_hold_for_every_statement",
        what: "2026-12-25 #1866: a run over a table another session holds locked stops at `tuning.lock_timeout_s` with exit 2, and a `query:` that sends no row for a long time stops at `tuning.statement_timeout_s` with exit 1; the statement that reads the column types waited without either limit on PostgreSQL, MySQL and SQL Server, and SQL Server timed only a read that sent rows. The same query chunked by a column stops as its `MIN` and `MAX` are asked, in `run` and in `check`; no engine timed that question. With neither setting written, the days of a `partition_by` wait for a lock past the default 30 s and the run delivers. An Oracle read and a MongoDB read wait for no such lock; on MongoDB the limit acts only where it is written, on the time the server works on a read",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_stop_class.rs",
            body: "every_statement_of_a_run_keeps_the_time_limits",
            stem: "time_limits_hold_for_every_statement",
        }),
    };
    TransitionFullThenIncremental => {
        matrix: ModeTransition,
        id: "full_then_incremental",
        what: "MT1 — mode: full stores no cursor; the first incremental run is a full pass",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "full_then_incremental",
            stem: "full_then_incremental",
        }),
    };
    TransitionTimeWindowThenIncremental => {
        matrix: ModeTransition,
        id: "time_window_then_incremental",
        what: "MT1 — time_window stores no cursor; full pass",
        codes: &[],
        needs: TIME_WINDOW_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "time_window_then_incremental",
            stem: "time_window_then_incremental",
        }),
    };
    TransitionRangeChunkedThenIncremental => {
        matrix: ModeTransition,
        id: "range_chunked_then_incremental",
        what: "MT1 — range chunking (chunk_column + chunk_checkpoint) keeps chunk_task state, never a cursor; full pass",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "range_chunked_then_incremental",
            stem: "range_chunked_then_incremental",
        }),
    };
    TransitionKeysetThenIncrementalSameKey => {
        matrix: ModeTransition,
        id: "keyset_then_incremental_same_key",
        what: "MT2 — keyset without chunk_checkpoint still records its final high-water; incremental on the key continues",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "keyset_then_incremental_same_key",
            stem: "keyset_then_incremental_same_key",
        }),
    };
    TransitionKeysetCheckpointThenIncrementalSameKey => {
        matrix: ModeTransition,
        id: "keyset_checkpoint_then_incremental_same_key",
        what: "MT2 — keyset with chunk_checkpoint (the init default); incremental on the key continues",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "keyset_checkpoint_then_incremental_same_key",
            stem: "keyset_checkpoint_then_incremental_same_key",
        }),
    };
    TransitionParallelKeysetThenIncrementalSameKey => {
        matrix: ModeTransition,
        id: "parallel_keyset_then_incremental_same_key",
        what: "MT2 — parallel keyset records the highest range max; incremental on the key continues. On MongoDB `parallel` pages, then `resume`",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "parallel_keyset_then_incremental_same_key",
            stem: "parallel_keyset_then_incremental_same_key",
        }),
    };
    TransitionKeysetThenIncrementalOtherColumn => {
        matrix: ModeTransition,
        id: "keyset_then_incremental_other_column",
        what: "MT3 — keyset on id, then incremental on server_time: refused, nothing exported; full pass after state reset (the field case)",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "keyset_then_incremental_other_column",
            stem: "keyset_then_incremental_other_column",
        }),
    };
    TransitionKeysetIncrementalKeyChange => {
        matrix: ModeTransition,
        id: "keyset_incremental_key_change",
        what: "MT3 — keyset_incremental on id, then on another unique key: BOTH keyset runners (sequential, and parallel, which reads the anchor in its own call) refuse their own anchor",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "keyset_incremental_key_change",
            stem: "keyset_incremental_key_change",
        }),
    };
    TransitionIncrementalThenKeysetIncrementalSameKey => {
        matrix: ModeTransition,
        id: "incremental_then_keyset_incremental_same_key",
        what: "MT2 — incremental on id, then keyset_incremental on id: continues from the incremental cursor",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_then_keyset_incremental_same_key",
            stem: "incremental_then_keyset_incremental_same_key",
        }),
    };
    TransitionIncrementalCursorChange => {
        matrix: ModeTransition,
        id: "incremental_cursor_change",
        what: "MT3 — cursor_column changed without a reset: refused; full pass after state reset",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_cursor_change",
            stem: "incremental_cursor_change",
        }),
    };
    TransitionIncrementalSingleToCoalesce => {
        matrix: ModeTransition,
        id: "incremental_single_to_coalesce",
        what: "MT3 — single_column → coalesce on the same primary changes the identity: refused (rows with a NULL primary were never exported)",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_single_to_coalesce",
            stem: "incremental_single_to_coalesce",
        }),
    };
    TransitionIncrementalAddingSettle => {
        matrix: ModeTransition,
        id: "incremental_adding_settle",
        what: "MT2 — adding settle keeps the identity: continues",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_adding_settle",
            stem: "incremental_adding_settle",
        }),
    };
    TransitionLegacyKeysetStateThenOtherColumn => {
        matrix: ModeTransition,
        id: "legacy_keyset_state_then_other_column",
        what: "MT5 — a pre-v26 keyset cursor (no identity) is attributed to the keyset run that wrote it: refused",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "legacy_keyset_state_then_other_column",
            stem: "legacy_keyset_state_then_other_column",
        }),
    };
    TransitionLegacyIncrementalStateThenOtherColumn => {
        matrix: ModeTransition,
        id: "legacy_incremental_state_then_other_column",
        what: "MT6 — a pre-v26 incremental cursor is attributed to the column the run's key descriptor (export_metrics.key_descriptor_json, v18+) names: refused; a row older than v18 records no identity anywhere — reset when changing the cursor",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "legacy_incremental_state_then_other_column",
            stem: "legacy_incremental_state_then_other_column",
        }),
    };
    TransitionResumedParallelKeysetThenIncremental => {
        matrix: ModeTransition,
        id: "resumed_parallel_keyset_then_incremental",
        what: "P-22 — a parallel keyset run resumed after a crash records the run's highest key: incremental on the key delivers nothing again",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "resumed_parallel_keyset_then_incremental",
            stem: "resumed_parallel_keyset_then_incremental",
        }),
    };
    TransitionIncrementalSourceUrlRespelled => {
        matrix: ModeTransition,
        id: "incremental_source_url_respelled",
        what: "P-18 — the same source spelled without its default port keeps its cursor: continues (the stored source key always names the port). On MongoDB the `resume` position is kept the same way",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "source_url_without_its_default_port_continues",
            stem: "source_url_without_its_default_port_continues",
        }),
    };
    TransitionIncrementalSourceCredentialsChanged => {
        matrix: ModeTransition,
        id: "incremental_source_credentials_changed",
        what: "the password of the source login is rotated, then the URL names another login under which the bare table name reads the same table: each run continues from the cursor and delivers only the new rows (the stored source key holds no user and no password); the old password is refused at connect (RIVET_SOURCE_CONNECT_FAILED) and delivers none of the rows that wait. A login that resolves the name to another schema's table is `incremental_login_picks_another_schema`",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_source_credentials_changed",
            stem: "incremental_source_credentials_changed",
        }),
    };
    TransitionPasswordHoldingAProperty => {
        matrix: ModeTransition,
        id: "password_holding_a_property_two_servers",
        what: "two servers read with one password that holds `;pwd=`, one export name, one state database: the second is a source of its own and its destination holds the table whole",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "a_password_holding_a_property_keeps_two_servers_apart",
            stem: "a_password_holding_a_property_keeps_two_servers_apart",
        }),
    };
    TransitionIncrementalSourceUrlMovedBetweenSlots => {
        matrix: ModeTransition,
        id: "incremental_source_url_moved_between_slots",
        what: "the same source URL moved from `url:` to `url_file:` and then to `url_env:` between runs: each run continues from the cursor and delivers only the new rows",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_source_url_moved_between_slots",
            stem: "incremental_source_url_moved_between_slots",
        }),
    };
    TransitionChunkedOverAnEmptyThenOneRowTable => {
        matrix: ModeTransition,
        id: "chunked_over_an_empty_then_one_row_table",
        what: "a range-chunked export over a table that is empty, then holds one row, then ten: every run exits 0 and delivers the table as it is, an empty pass delivers nothing, and `validate` passes after each",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "chunked_over_an_empty_then_one_row_table",
            stem: "chunked_over_an_empty_then_one_row_table",
        }),
    };
    TransitionIncrementalFirstRunOverAnEmptyTable => {
        matrix: ModeTransition,
        id: "incremental_first_run_over_an_empty_table",
        what: "the first run of an incremental export finds its table empty: exit 0 and nothing delivered; the rows that arrive later are delivered whole by the next run, and the run after that delivers only the newer ones",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_first_run_over_an_empty_table",
            stem: "incremental_first_run_over_an_empty_table",
        }),
    };
    TransitionIncrementalOneExportRunAloneThenAll => {
        matrix: ModeTransition,
        id: "incremental_one_export_run_alone_then_all",
        what: "two incremental exports in one config: `run --export <first>` three times while both tables grow delivers the first export's new rows each time and nothing of the second; a run of both then delivers the first's newest rows and the second's table whole, every row once",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_one_export_run_alone_then_all",
            stem: "incremental_one_export_run_alone_then_all",
        }),
    };
    TransitionIncrementalQueryFilterEdited => {
        matrix: ModeTransition,
        id: "incremental_query_filter_edited",
        what: "MT8 — an edited `query:` filter under the same FROM is another stream: refused twice (RIVET_STATE_CURSOR_STREAM_MISMATCH); the filter restored continues, `state reset` delivers the new filter's rows in full, `state accept` keeps the cursor (the new filter's rows above it only, journaled, and the run after it continues), another destination is refused again",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_query_filter_edited",
            stem: "incremental_query_filter_edited",
        }),
    };
    TransitionIncrementalQueryFilterEditedRefusal => {
        matrix: ModeTransition,
        id: "incremental_query_filter_edited_refusal",
        what: "MT8 — the edited-filter refusal alone, twice, nothing written; no remedy is walked, so a Postgres-state run grades it in full",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_query_filter_edited_is_refused_twice",
            stem: "incremental_query_filter_edited_is_refused_twice",
        }),
    };
    TransitionIncrementalQueryCosmeticEditAccepted => {
        matrix: ModeTransition,
        id: "incremental_query_cosmetic_edit_accepted",
        what: "MT8 — a cosmetic edit of the text after FROM (an alias renamed, two predicates swapped) is refused twice like any other edit; `rivet state accept` keeps the cursor, the acceptance is in the journal, and the next two runs continue from it",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_query_cosmetic_edit_is_refused_until_accepted",
            stem: "incremental_query_cosmetic_edit_is_refused_until_accepted",
        }),
    };
    TransitionIncrementalQueryParamValueChanges => {
        matrix: ModeTransition,
        id: "incremental_query_param_value_changes",
        what: "MT8 — a `${param}` in the filter whose value changes between runs (by --param, then by the environment) is the same stream: the run continues from the stored cursor with no refusal and no new WARN line; an edit of the query text around the placeholder is refused twice",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_query_param_value_changes_between_runs",
            stem: "incremental_query_param_value_changes_between_runs",
        }),
    };
    TransitionIncrementalOtherSchemaSameTableRefusal => {
        matrix: ModeTransition,
        id: "incremental_other_schema_same_table_refusal",
        what: "MT8 — the other-schema refusal alone, twice, nothing written; no remedy is walked, so a Postgres-state run grades it in full. One cell: PostgreSQL's `search_path`. On MySQL the schema is the database, which is part of the source's identity. Where the login chooses the schema (SQL Server, Oracle, PostgreSQL's default `$user`) the row is `incremental_login_picks_another_schema`",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mode_transition.rs",
            test: "same_table_in_another_schema_is_refused_twice_postgres",
        }),
    };
    TransitionIncrementalOtherSchemaSameTable => {
        matrix: ModeTransition,
        id: "incremental_other_schema_same_table",
        what: "MT8 — the same table name in another schema (search_path in the URL) is another stream: refused twice (RIVET_STATE_CURSOR_STREAM_MISMATCH); the source restored continues, `state reset` delivers the other schema's rows in full, `state accept` keeps the cursor (the other schema's rows above it only), another destination is refused again. One cell: PostgreSQL's `search_path`. On MySQL the schema is the database, which is part of the source's identity. Where the login chooses the schema (SQL Server, Oracle, PostgreSQL's default `$user`) the row is `incremental_login_picks_another_schema`",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mode_transition.rs",
            test: "same_table_in_another_schema_is_another_stream_postgres",
        }),
    };
    TransitionIncrementalLoginPicksAnotherSchema => {
        matrix: ModeTransition,
        id: "incremental_login_picks_another_schema",
        what: "MT8 — only the login of the source URL changes and the table is named without a schema: where the login picks the schema (PostgreSQL's default `$user`, SQL Server's default schema, an Oracle user) that is another stream and is refused like another `search_path`; on MySQL the database is in the URL, so the run continues from the cursor",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_login_picks_another_schema",
            stem: "incremental_login_picks_another_schema",
        }),
    };
    TransitionIncrementalDatabaseDiffersOnlyInCase => {
        matrix: ModeTransition,
        id: "incremental_database_differs_only_in_case",
        what: "MT8 — only the letter case of the database in the source URL changes, over a view of the same name: where the server holds two such databases (PostgreSQL, MySQL) the other one is another stream, refused twice (RIVET_STATE_CURSOR_STREAM_MISMATCH), and the source restored, `state reset` and `state accept` each deliver; on the SQL Server of the stand and on Oracle it is the same database, so the run continues from the cursor",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_database_differs_only_in_case",
            stem: "incremental_database_differs_only_in_case",
        }),
    };
    TransitionInterruptedRunLoginPicksAnotherSchema => {
        matrix: ModeTransition,
        id: "interrupted_run_login_picks_another_schema",
        what: "an interrupted range-chunk run resumed after only the login of the source URL changed, where that login finds the bare table name in another schema: refused twice (RIVET_STATE_RUN_SHAPE_CHANGED), the first login finishes the run and `state reset-chunks` starts a full pass; on MySQL the database is in the URL, so the resume finishes the run",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "an_interrupted_run_login_picks_another_schema",
            stem: "an_interrupted_run_login_picks_another_schema",
        }),
    };
    TransitionIncrementalTableCreatedAgain => {
        matrix: ModeTransition,
        id: "incremental_table_dropped_and_created_again",
        what: "MT8 — the source table is dropped and created again under its name, with the rows it held and three more: another stream, told by the number the catalog gives a table, refused twice by `run` and once by `check` and `plan`; `state accept` continues from the cursor, `state reset` and an export of its own deliver the table in full; on MySQL, whose catalog shows a login no such number, the run continues from the cursor",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_table_dropped_and_created_again",
            stem: "incremental_table_dropped_and_created_again",
        }),
    };
    TransitionInterruptedRunTableCreatedAgain => {
        matrix: ModeTransition,
        id: "interrupted_run_table_dropped_and_created_again",
        what: "an interrupted range-chunk run resumed after its table was dropped and created again: refused twice (RIVET_STATE_RUN_SHAPE_CHANGED), `state reset-chunks` starts a full pass; on MySQL, whose catalog shows a login no number of a table, the resume finishes the run",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "an_interrupted_run_table_created_again",
            stem: "an_interrupted_run_table_created_again",
        }),
    };
    TransitionIncrementalRepointedAtAnotherTable => {
        matrix: ModeTransition,
        id: "incremental_repointed_at_another_table",
        what: "one config repointed in place (table:): refused twice; full pass of the new table after state reset",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_repointed_at_another_table",
            stem: "incremental_repointed_at_another_table",
        }),
    };
    TransitionIncrementalQueryRepointedAtAnotherTable => {
        matrix: ModeTransition,
        id: "incremental_query_repointed_at_another_table",
        what: "the rivet init shape (query:): a column added to the SELECT keeps the cursor; another FROM table is refused twice",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "stream_query_repoint",
            stem: "incremental_query_repointed_at_another_table",
        }),
    };
    TransitionKeysetIncrementalRepointedAtAnotherTable => {
        matrix: ModeTransition,
        id: "keyset_incremental_repointed_at_another_table",
        what: "keyset_incremental high-water (Mongo: resume) repointed in place: refused twice",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "keyset_incremental_repointed_at_another_table",
            stem: "keyset_incremental_repointed_at_another_table",
        }),
    };
    TransitionParallelKeysetIncrementalRepointedAtAnotherTable => {
        matrix: ModeTransition,
        id: "parallel_keyset_incremental_repointed_at_another_table",
        what: "parallel keyset_incremental anchor repointed in place: refused twice. On MongoDB plain `parallel` pages continue nothing, so nothing is refused and the other collection is read whole",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "parallel_keyset_incremental_repointed_at_another_table",
            stem: "parallel_keyset_incremental_repointed_at_another_table",
        }),
    };
    TransitionSharedNameAnotherTable => {
        matrix: ModeTransition,
        id: "shared_name_another_table",
        what: "two configs, one export name, one state database, two tables: the second is refused twice until it has its own name (separate config files on a Postgres state; on SQLite the second config takes the first one's directory, where its state file lives)",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "incremental_shared_name_another_table",
            stem: "incremental_shared_name_another_table",
        }),
    };
    TransitionCrashedKeysetThenIncrementalFinishTheRun => {
        matrix: ModeTransition,
        id: "crashed_keyset_then_incremental_finish_the_run",
        what: "MT9 — crashed keyset checkpoint run, then incremental: refused twice; the keyset settings restored finish the run, and incremental then continues from its high-water",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_keyset_then_incremental_finish_the_run",
            stem: "crashed_keyset_then_incremental_finish_the_run",
        }),
    };
    TransitionCrashedKeysetThenIncrementalReset => {
        matrix: ModeTransition,
        id: "crashed_keyset_then_incremental_reset",
        what: "MT9 — crashed keyset checkpoint run, then incremental: refused twice; `rivet state reset` abandons the run and incremental does a full pass",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_keyset_then_incremental_reset",
            stem: "crashed_keyset_then_incremental_reset",
        }),
    };
    TransitionCrashedRangeChunkThenIncrementalFinishTheRun => {
        matrix: ModeTransition,
        id: "crashed_range_chunk_then_incremental_finish_the_run",
        what: "MT9 — crashed range-chunk checkpoint run, then incremental: refused twice; the chunk settings restored finish the run, and incremental then does its MT1 full pass",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_range_chunk_then_incremental_finish_the_run",
            stem: "crashed_range_chunk_then_incremental_finish_the_run",
        }),
    };
    TransitionCrashedRangeChunkThenIncrementalReset => {
        matrix: ModeTransition,
        id: "crashed_range_chunk_then_incremental_reset",
        what: "MT9 — crashed range-chunk checkpoint run, then incremental: refused twice; `rivet state reset-chunks` abandons the run and incremental does a full pass",
        codes: &[],
        needs: CHUNKED_AND_INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_range_chunk_then_incremental_reset",
            stem: "crashed_range_chunk_then_incremental_reset",
        }),
    };
    TransitionCrashedRangeChunkThenCheckpointRemovedFinishTheRun => {
        matrix: ModeTransition,
        id: "crashed_range_chunk_then_checkpoint_removed_finish_the_run",
        what: "MT10 — crashed range-chunk checkpoint run, then the same mode without `chunk_checkpoint`: refused twice; the checkpoint restored finishes the run; the uncheckpointed run then delivers the source as it is, and the checkpoint back on starts a fresh run",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_range_chunk_then_checkpoint_removed_finish_the_run",
            stem: "crashed_range_chunk_then_checkpoint_removed_finish_the_run",
        }),
    };
    TransitionCrashedRangeChunkThenCheckpointRemovedReset => {
        matrix: ModeTransition,
        id: "crashed_range_chunk_then_checkpoint_removed_reset",
        what: "MT10 — crashed range-chunk checkpoint run, then the same mode without `chunk_checkpoint`: refused twice; `rivet state reset-chunks` abandons the run; the uncheckpointed run then delivers the source as it is, and the checkpoint back on starts a fresh run",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_range_chunk_then_checkpoint_removed_reset",
            stem: "crashed_range_chunk_then_checkpoint_removed_reset",
        }),
    };
    TransitionAOneChunkRangeRunWithoutItsCheckpointIsRefusedAsItsOwnModeFinishTheRun => {
        matrix: ModeTransition,
        id: "a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_finish_the_run",
        what: "MT10 — crashed range-chunk checkpoint run over a table that fits in one chunk, then the same mode without `chunk_checkpoint` (planned as a single pass): refused twice with the checkpoint wording; the checkpoint restored finishes the run; the single pass then delivers the source as it is, and the checkpoint back on starts a fresh run",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "one_chunk_range_run_without_its_checkpoint_finished",
            stem: "a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_finish_the_run",
        }),
    };
    TransitionAOneChunkRangeRunWithoutItsCheckpointIsRefusedAsItsOwnModeReset => {
        matrix: ModeTransition,
        id: "a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_reset",
        what: "MT10 — crashed range-chunk checkpoint run over a table that fits in one chunk, then the same mode without `chunk_checkpoint` (planned as a single pass): refused twice with the checkpoint wording; `rivet state reset-chunks` abandons the run; the single pass then delivers the source as it is, and the checkpoint back on starts a fresh run",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "one_chunk_range_run_without_its_checkpoint_reset",
            stem: "a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_reset",
        }),
    };
    TransitionAOneChunkAutoKeysetRunWithoutItsCheckpointIsRefusedAsItsOwnModeFinishTheRun => {
        matrix: ModeTransition,
        id: "a_one_chunk_auto_keyset_run_without_its_checkpoint_is_refused_as_its_own_mode_finish_the_run",
        what: "MT10 — the same over MySQL's auto-selected keyset key (no `chunk_column`, no single-integer primary key): refused twice with the checkpoint wording; the checkpoint restored finishes the run; the single pass then delivers the source as it is. One engine: only on MySQL does the planner page a unique key by keyset on its own (ADR-0020).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mode_transition.rs",
            test: "a_one_chunk_auto_keyset_run_without_its_checkpoint_is_refused_as_its_own_mode_finish_the_run_mysql",
        }),
    };
    TransitionAOneChunkAutoKeysetRunWithoutItsCheckpointIsRefusedAsItsOwnModeReset => {
        matrix: ModeTransition,
        id: "a_one_chunk_auto_keyset_run_without_its_checkpoint_is_refused_as_its_own_mode_reset",
        what: "MT10 — the same over MySQL's auto-selected keyset key (no `chunk_column`, no single-integer primary key): refused twice with the checkpoint wording; `rivet state reset` abandons the run; the single pass then delivers the source as it is. One engine: only on MySQL does the planner page a unique key by keyset on its own (ADR-0020).",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mode_transition.rs",
            test: "a_one_chunk_auto_keyset_run_without_its_checkpoint_is_refused_as_its_own_mode_reset_mysql",
        }),
    };
    TransitionCrashedKeysetThenCheckpointRemovedFinishTheRun => {
        matrix: ModeTransition,
        id: "crashed_keyset_then_checkpoint_removed_finish_the_run",
        what: "MT10 — crashed keyset checkpoint run, then the same mode without `chunk_checkpoint` (Mongo: without `resume`): refused twice; the checkpoint restored finishes the run; the uncheckpointed run then delivers the source as it is, and the checkpoint back on starts a fresh run",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_keyset_then_checkpoint_removed_finish_the_run",
            stem: "crashed_keyset_then_checkpoint_removed_finish_the_run",
        }),
    };
    TransitionCrashedKeysetThenCheckpointRemovedReset => {
        matrix: ModeTransition,
        id: "crashed_keyset_then_checkpoint_removed_reset",
        what: "MT10 — crashed keyset checkpoint run, then the same mode without `chunk_checkpoint` (Mongo: without `resume`): refused twice; `rivet state reset` abandons the run; the uncheckpointed run then delivers the source as it is, and the checkpoint back on starts a fresh run",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_keyset_then_checkpoint_removed_reset",
            stem: "crashed_keyset_then_checkpoint_removed_reset",
        }),
    };
    TransitionCrashedParallelKeysetThenCheckpointRemovedFinishTheRun => {
        matrix: ModeTransition,
        id: "crashed_parallel_keyset_then_checkpoint_removed_finish_the_run",
        what: "MT10 — crashed parallel keyset checkpoint run, then the same mode without `chunk_checkpoint`: refused twice; the checkpoint restored finishes the run; the uncheckpointed run then delivers the source as it is, and the checkpoint back on starts a fresh run",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_parallel_keyset_then_checkpoint_removed_finish_the_run",
            stem: "crashed_parallel_keyset_then_checkpoint_removed_finish_the_run",
        }),
    };
    TransitionCrashedParallelKeysetThenCheckpointRemovedReset => {
        matrix: ModeTransition,
        id: "crashed_parallel_keyset_then_checkpoint_removed_reset",
        what: "MT10 — crashed parallel keyset checkpoint run, then the same mode without `chunk_checkpoint`: refused twice; `rivet state reset` abandons the run; the uncheckpointed run then delivers the source as it is, and the checkpoint back on starts a fresh run",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "crashed_parallel_keyset_then_checkpoint_removed_reset",
            stem: "crashed_parallel_keyset_then_checkpoint_removed_reset",
        }),
    };
    TransitionRangeChunkSharedNameAnotherSource => {
        matrix: ModeTransition,
        id: "range_chunk_shared_name_another_source",
        what: "two configs, one export name, one state database, two databases: neither adopts the other's interrupted chunk run",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_mode_transition.rs",
            body: "range_chunk_shared_name_another_source",
            stem: "range_chunk_shared_name_another_source",
        }),
    };
    TransitionPartitionResetParent => {
        matrix: ModeTransition,
        id: "partition_reset_parent",
        what: "PR1 — `state reset -e <parent>` of an incremental `partition_by` export clears the cursor and progression rows of every stored partition (and the export's own); the next run into an empty destination delivers every source row, read back from the parquet",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_parent",
            stem: "partition_reset_parent",
        }),
    };
    TransitionPartitionResetChild => {
        matrix: ModeTransition,
        id: "partition_reset_child",
        what: "PR2 — `state reset -e <parent>__<value>`, the name every cursor refusal prints, clears that partition only; the next run delivers that partition's rows and no other partition's",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_child",
            stem: "partition_reset_child",
        }),
    };
    TransitionPartitionResetUnknownChild => {
        matrix: ModeTransition,
        id: "partition_reset_unknown_child",
        what: "PR3 — `state reset -e <parent>__<value>` of a partition the state does not hold is refused with RIVET_CLI_EXPORT_UNKNOWN and changes no row",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_unknown_child",
            stem: "partition_reset_unknown_child",
        }),
    };
    TransitionPartitionResetFull => {
        matrix: ModeTransition,
        id: "partition_reset_full",
        what: "PR4 — mode full + `partition_by` keeps no cursor: `state reset` prints its line, changes no row, and the next run delivers every row again",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_full",
            stem: "partition_reset_full",
        }),
    };
    TransitionPartitionResetPlain => {
        matrix: ModeTransition,
        id: "partition_reset_plain",
        what: "PR5 — a plain incremental export: `state reset` clears its one cursor row and the next run delivers every row; on MongoDB the same for the stored position of a `resume` export",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_plain",
            stem: "partition_reset_plain",
        }),
    };
    TransitionPartitionResetFamily => {
        matrix: ModeTransition,
        id: "partition_reset_family",
        what: "PR6 — `state reset -e <parent>` of a family larger than the files one process may hold open (300 stored partitions, 256-file cap, SQLite state) clears every partition and the next run delivers every row",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_family",
            stem: "partition_reset_family",
        }),
    };
    TransitionPartitionResetFamilyPgState => {
        matrix: ModeTransition,
        id: "partition_reset_family_pg_state",
        what: "PR7 — the same family on a Postgres state: every partition goes and the next run delivers every row",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_family_pg_state",
            stem: "partition_reset_family_pg_state",
        }),
    };
    TransitionPartitionResetRespelled => {
        matrix: ModeTransition,
        id: "partition_reset_respelled",
        what: "PR8 — partitions stored under the source spelled without its default port, with no boundary row, go with a reset of the parent and the next run delivers every row",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_respelled",
            stem: "partition_reset_respelled",
        }),
    };
    TransitionPartitionAcceptRespelled => {
        matrix: ModeTransition,
        id: "partition_accept_respelled",
        what: "PR8a — partitions whose cursors, or whose killed range run, are held under another address of the server stop the run with RIVET_STATE_CURSOR_SOURCE_RESPELLED; `rivet state accept` of the parent moves them and the next run delivers every row once",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_accept_respelled",
            stem: "partition_accept_respelled",
        }),
    };
    TransitionPartitionResetCrossSource => {
        matrix: ModeTransition,
        id: "partition_reset_cross_source",
        what: "PR9 — a reset of the parent leaves the same-named export's partition of another source: its cursor row and boundary row stay",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_cross_source",
            stem: "partition_reset_cross_source",
        }),
    };
    TransitionPartitionResetChildLease => {
        matrix: ModeTransition,
        id: "partition_reset_child_lease",
        what: "PR10 — a live run holding one partition's lease stops `state reset -e <parent>`: `--lock-wait 0` with RIVET_STATE_RUN_IN_PROGRESS, `--lock-wait 2` with RIVET_STATE_LOCK_TIMEOUT and \"nothing was done\", state untouched in both; a wait that outlasts the run clears every partition",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_child_lease",
            stem: "partition_reset_child_lease",
        }),
    };
    TransitionPartitionResetChildLeasePgState => {
        matrix: ModeTransition,
        id: "partition_reset_child_lease_pg_state",
        what: "PR11 — the same live run on a Postgres state",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_child_lease_pg_state",
            stem: "partition_reset_child_lease_pg_state",
        }),
    };
    TransitionPartitionResetLabels => {
        matrix: ModeTransition,
        id: "partition_reset_labels",
        what: "PR12 — a reset of the parent takes the stored names whose suffix is a day, month, year or null label and leaves an undeclared `<parent>__archive`, an impossible date and `<parent>__x__<date>` as they were; the next run delivers every row",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_labels",
            stem: "partition_reset_labels",
        }),
    };
    TransitionPartitionResetGranularity => {
        matrix: ModeTransition,
        id: "partition_reset_granularity",
        what: "PR15 — an export whose `partition_granularity` was changed after its partitions were stored: `state progression --export` shows the partitions stored under the old labels, a reset of the export clears every one of them, and the next run at the old granularity delivers every row",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_granularity",
            stem: "partition_reset_granularity",
        }),
    };
    TransitionPartitionResetGranularityPgState => {
        matrix: ModeTransition,
        id: "partition_reset_granularity_pg_state",
        what: "PR16 — the same on a Postgres state: an export whose `partition_granularity` was changed after its partitions were stored: `state progression --export` shows the partitions stored under the old labels, a reset of the export clears every one of them, and the next run at the old granularity delivers every row",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_granularity_pg_state",
            stem: "partition_reset_granularity_pg_state",
        }),
    };
    TransitionPartitionResetInspect => {
        matrix: ModeTransition,
        id: "partition_reset_inspect",
        what: "PR13 — `state files|chunks|progression`, `journal` and `metrics` with `--export <parent>__typo` or a label the state does not hold are refused with RIVET_CLI_EXPORT_UNKNOWN (exit 1), and `state progression --export <held partition>` shows that partition",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_inspect",
            stem: "partition_reset_inspect",
        }),
    };
    TransitionPartitionResetChunked => {
        matrix: ModeTransition,
        id: "partition_reset_chunked",
        what: "PR14 — a chunked export with `partition_by`: a reset of the parent clears the boundary of a partition whose chunk runs are of this source and keeps the boundary of a partition whose chunk runs are all of another source; the next run delivers every row",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_reset_partition.rs",
            body: "partition_reset_chunked",
            stem: "partition_reset_chunked",
        }),
    };
    ResilienceChunkedCrashAfterChunkComplete => {
        matrix: Resilience,
        id: "chunked_crash_after_chunk_complete",
        what: "`chunk_checkpoint`, a crash after a chunk's task commits, then `--resume`: the finished chunk does not run again and every row is delivered once, on both state backends.",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_chunked_recovery.rs",
            body: "range_checkpoint_resume_after_a_crash_after_commit",
            stem: "range_crash_after_commit_resume_checkpoint",
        }),
    };
    ResilienceParallelChunkedCrashRecovery => {
        matrix: Resilience,
        id: "parallel_chunked_crash_recovery",
        what: "`chunk_checkpoint` with `parallel: 4`, a worker panic after a chunk's task commits, then `--resume`: the run is finished, no chunk is recorded twice and every row is delivered once, on both state backends.",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_chunked_recovery.rs",
            body: "parallel_checkpoint_resume_after_a_crash_after_commit",
            stem: "parallel_range_crash_resume_checkpoint",
        }),
    };
    ResilienceParallelRangeCrashBeforeCommit => {
        matrix: Resilience,
        id: "parallel_range_crash_before_commit",
        what: "`parallel` with `chunk_checkpoint`, a crash after a chunk's file is recorded and before its task commits, then `--resume` with another worker count: the chunk runs again (at-least-once), its first part is out of the destination's reach and every id lands once, on both state backends.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_chunked_recovery.rs",
            body: "parallel_checkpoint_resume_after_a_crash_before_commit",
            stem: "parallel_range_crash_before_commit",
        }),
    };
    ResiliencePermanentSqlErrorNotRetried => {
        matrix: Resilience,
        id: "permanent_sql_error_not_retried",
        what: "A query the server cannot parse, with `max_retries: 5`: the run ends at once, records the server's own error and no retry.",
        codes: &[],
        needs: &[Capability::Mode(ExportMode::Chunked)],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_retry_and_faults.rs",
            body: "a_permanent_sql_error_is_not_retried",
            stem: "permanent_sql_error_not_retried",
        }),
    };
    ResilienceParallelKeysetCrashRecovery => {
        matrix: Resilience,
        id: "parallel_keyset_crash_recovery",
        what: "`chunk_by_key` with `parallel: 4` and `chunk_checkpoint` (on MongoDB `page_size` with `parallel: 4` and `resume: true`), a hard exit after one key range commits (the unit of recovery is the range, not the chunk), then a re-run: the finished range is adopted, the manifest declares every row and none is delivered twice.",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_keyset_parallel.rs",
            body: "parallel_keyset_rerun_after_a_range_committed",
            stem: "parallel_keyset_crash_recovery",
        }),
    };
    ResilienceParallelKeysetOracleEveryHook => {
        matrix: Resilience,
        id: "parallel_keyset_crash_recovery__oracle_every_hook",
        what: "Oracle: the parallel keyset runner faulted at a range's start, mid-range and after a range commits, then recovered, loses no row.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "every_parallel_keyset_runner_hook_loses_nothing_on_oracle",
        }),
    };
    ResilienceMongoCrashAfterAPageCommits => {
        matrix: Resilience,
        id: "mongo_resume_crash_after_a_page_commits",
        what: "MongoDB: `page_size` with `resume: true`, a crash after the first page's position commits, then a re-run: the manifests declare every document once, that page included.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_mongo_crash_recovery.rs",
            test: "mongo_resume_crash_after_keyset_page_recovers_manifest_driven",
        }),
    };
    ResiliencePartNameNoClobberBatch => {
        matrix: Resilience,
        id: "part_name_no_clobber_batch",
        what: "six incremental runs back to back into one prefix, one new row each: no run overwrites another's part or manifest copy.",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_resume.rs",
            body: "rapid_incremental_runs_keep_every_part",
            stem: "rapid_incremental_runs_keep_every_part",
        }),
    };
    ResilienceSigkillCommitWindow => {
        matrix: Resilience,
        id: "sigkill_commit_window",
        what: "a real SIGKILL between the staged write and the rename leaves no half-committed file. One cell on PostgreSQL: the commit seam (crates/rivet-delivery/src/destination/local.rs, src/pipeline/commit.rs) reads no engine.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_cli_flags.rs",
            test: "sigkill_in_commit_window_leaves_no_committed_file",
        }),
    };
    ResilienceDestinationOutageLoud => {
        matrix: Resilience,
        id: "destination_outage_loud",
        what: "an S3 endpoint that cannot be reached fails the run, and an export of the same table to one that can be reached succeeds; the test itself reads only the two exit codes. One cell on PostgreSQL: the destination write seam (destination::create_destination, commit::write_part_file) reads no engine.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_chaos.rs",
            test: "s3_export_recovers_when_destination_comes_back_after_transient_outage",
        }),
    };
    ResilienceSourceConnectionCutMidRowRetried => {
        matrix: Resilience,
        id: "source_connection_cut_mid_row_retried",
        what: "a source connection cut while the rows are being read is retried on a fresh connection and the export delivers every source row exactly once",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cut_mid_read.rs",
            body: "a_connection_cut_mid_read_is_retried",
            stem: "a_connection_cut_mid_read_is_retried",
        }),
    };
    ResiliencePausedRunReadsOn => {
        matrix: Resilience,
        id: "paused_run_reads_on",
        what: "a run stopped by SIGSTOP and continued by SIGCONT while it waits for the source's next rows ends with exit 0 and delivers every source row exactly once",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_resume.rs",
            body: "a_run_paused_while_it_waits_for_rows_delivers_each_once",
            stem: "a_run_paused_while_it_waits_for_rows_delivers_each_once",
        }),
    };
    ResiliencePausedRunByKeyReadsOn => {
        matrix: Resilience,
        id: "paused_run_by_key_reads_on",
        what: "a run by key that has written a file is stopped by SIGSTOP and continued by SIGCONT while it waits for the source's next rows: it ends with exit 0 and delivers every source row exactly once, with no retry, which would repeat rows",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_resume.rs",
            body: "a_run_by_key_paused_after_its_first_file_delivers_each_once",
            stem: "a_run_by_key_paused_after_its_first_file_delivers_each_once",
        }),
    };
    ResilienceStateStoreWriteFailLoud => {
        matrix: Resilience,
        id: "state_store_write_fail_loud",
        what: "a state store that cannot be written (SQLite rivet_state.db) fails the run loudly, never a success that skips the cursor. One cell on PostgreSQL: the state store (crates/rivet-state/src/state) reads no engine.",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_resume.rs",
            test: "incremental_export_with_unwritable_state_db_fails_loud_not_silent",
        }),
    };
    SabotageRefusalStateUrlTlsRequired => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_url_tls_required",
        what: "RIVET_STATE_URL_TLS_REQUIRED: a PostgreSQL state URL for a remote host that names no `sslmode`",
        codes: &[codes::STATE_URL_TLS_REQUIRED],
        body: Body::External(External { file: "tests/live/live_pg_state.rs", test: "a_remote_pg_state_without_tls_is_refused_by_code_and_sslmode_disable_opts_out" }),
    };
    SabotageRefusalStateUrlLeavesStateBehind => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_url_leaves_state_behind",
        what: "RIVET_STATE_URL_LEAVES_STATE_BEHIND: `RIVET_STATE_URL=sqlite:<path>` naming an empty file while the file beside the config holds the state; unsetting the variable delivers, another empty file refuses",
        codes: &[codes::STATE_URL_LEAVES_STATE_BEHIND],
        body: Body::External(External { file: "tests/live/live_pg_state.rs", test: "a_sqlite_state_url_that_leaves_the_state_behind_is_refused_and_walked_out" }),
    };
    SabotageRefusalSourceCdcCheckpointShared => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_cdc_checkpoint_shared",
        what: "RIVET_SOURCE_CDC_CHECKPOINT_SHARED: a second config written as a copy of the first (one checkpoint, the destination pointed elsewhere) is refused by code on every run before it reads a change while the first keeps delivering; a checkpoint of its own delivers the source, and deleting the shared file alone leaves the refusal",
        codes: &[codes::SOURCE_CDC_CHECKPOINT_SHARED],
        needs: CDC,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_operator_contract.rs", body: "a_checkpoint_another_config_reads_is_refused_and_walked_out", stem: "a_checkpoint_another_config_reads_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateCopyTargetNotEmpty => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_copy_target_not_empty",
        what: "RIVET_STATE_COPY_TARGET_NOT_EMPTY: `rivet state copy` into a PostgreSQL state that already holds state rows (the second copy of one SQLite state), refused before any row is written",
        codes: &[
            codes::STATE_COPY_TARGET_NOT_EMPTY,
            codes::STATE_COPY_COUNT_MISMATCH,
        ],
        body: Body::External(External { file: "tests/live/live_init_delta.rs", test: "a_state_copy_into_a_state_with_rows_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateCopyBesideLiveRun => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_copy_beside_live_run",
        what: "RIVET_STATE_COPY_BESIDE_LIVE_RUN: `rivet state copy` beside a live checkpointed run on the SQLite state it reads is refused as busy, into another target too, and leaves no mark; once the run has ended the copy passes, the file is refused and the copy takes the next run",
        codes: &[codes::STATE_COPY_BESIDE_LIVE_RUN],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_state_copy.rs", body: "a_state_copy_beside_a_live_run_is_refused_and_walked_out", stem: "a_state_copy_beside_a_live_run_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateCopiedAway => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_copied_away",
        what: "RIVET_STATE_COPIED_AWAY: after `rivet state copy` a command without RIVET_STATE_URL, or with one that names the old file, is refused; the PostgreSQL state delivers, and so does the file once its mark is deleted; a copy that failed leaves the file in use",
        codes: &[codes::STATE_COPIED_AWAY],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_state_copy.rs", body: "a_run_on_a_copied_state_is_refused_and_walked_out", stem: "a_run_on_a_copied_state_is_refused_and_walked_out" }),
    };
    SabotageRefusalSourceSessionTimeZoneNotApplied => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_session_time_zone_not_applied",
        what: "RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED: a MySQL session still off UTC after rivet's `SET time_zone` (a proxy answered it without forwarding); a direct connection delivers, the same run again through the proxy refuses",
        codes: &[codes::SOURCE_SESSION_TIME_ZONE_NOT_APPLIED],
        body: Body::External(External { file: "tests/live/live_pool_safety.rs", test: "a_session_time_zone_the_proxy_dropped_is_refused_before_a_row_is_read" }),
    };
    SabotageRefusalStateCursorOwnerMismatch => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_cursor_owner_mismatch",
        what: "RIVET_STATE_CURSOR_OWNER_MISMATCH: `cursor_column` changed with no reset; both named remedies deliver, `state reset-chunks` (the sibling command) leaves the refusal",
        codes: &[codes::STATE_CURSOR_OWNER_MISMATCH],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_changed_cursor_column_is_refused_and_walked_out", stem: "a_changed_cursor_column_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateCursorIncomparable => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_cursor_incomparable",
        what: "RIVET_STATE_CURSOR_INCOMPARABLE: a stored cursor the source cannot compare with the cursor column; `rivet state reset` delivers, `state reset-chunks` (the sibling command) leaves the refusal. MySQL compares such a cursor as 0 and never refuses: its cell checks that the next run reads the table from its start and delivers the source",
        codes: &[codes::STATE_CURSOR_INCOMPARABLE],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again", stem: "a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again" }),
    };
    SabotageRefusalStateCursorPastManifest => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_cursor_past_manifest",
        what: "RIVET_STATE_CURSOR_PAST_MANIFEST: a stored cursor past the `cursor_high` of the destination's success manifest; `rivet state reset` delivers, `state reset-chunks` (the sibling command) leaves the refusal",
        codes: &[codes::STATE_CURSOR_PAST_MANIFEST],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_cursor_past_the_manifest_is_refused_and_walked_out", stem: "a_cursor_past_the_manifest_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateCursorPastSource => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_cursor_past_source",
        what: "RIVET_STATE_CURSOR_PAST_SOURCE: an incremental export (MongoDB: a `resume: true` export; SQL engines also `keyset_incremental`) whose newest source rows were deleted, then all of them; `state reset` over an emptied destination and the export under another name and destination deliver the source whole, `state accept` continues after the newest row left and is refused over an empty source, `state reset-chunks` leaves the refusal",
        codes: &[codes::STATE_CURSOR_PAST_SOURCE],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_source_whose_newest_rows_are_gone_is_refused_and_walked_out", stem: "a_source_whose_newest_rows_are_gone_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateCursorStreamMismatch => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_cursor_stream_mismatch",
        what: "RIVET_STATE_CURSOR_STREAM_MISMATCH: an incremental export repointed at another table; own names and `state reset` deliver, `state reset-chunks` leaves the refusal (`state accept`, the third named remedy, is walked by incremental_query_filter_edited and incremental_query_cosmetic_edit_accepted in docs/mode-transition-matrix.yaml)",
        codes: &[codes::STATE_CURSOR_STREAM_MISMATCH],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_repointed_incremental_export_is_refused_and_walked_out", stem: "a_repointed_incremental_export_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateInterruptedRunOwnerMismatchMongo => {
        matrix: Sabotage,
        id: "refusal_state_interrupted_run_owner_mismatch_mongo",
        what: "an unfinished MongoDB `resume: true` run and the export now runs without `resume`; both named remedies deliver, an emptied destination leaves the refusal",
        codes: &[codes::STATE_INTERRUPTED_RUN_OWNER_MISMATCH],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "an_unfinished_mongo_resume_run_without_resume_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateInterruptedRunOwnerMismatch => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_interrupted_run_owner_mismatch",
        what: "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH: an unfinished range-chunk run and the export now runs as `incremental`; both named remedies deliver, `state reset` and an emptied destination leave the refusal",
        codes: &[codes::STATE_INTERRUPTED_RUN_OWNER_MISMATCH],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out", stem: "an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateChunkPlanChanged => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_chunk_plan_changed",
        what: "RIVET_STATE_CHUNK_PLAN_CHANGED: an unfinished range-chunk run and a run under another `chunk_size`; restoring the settings and `state reset-chunks` deliver, `state reset` leaves the refusal",
        codes: &[codes::STATE_CHUNK_PLAN_CHANGED],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_changed_chunk_plan_is_refused_on_resume_and_walked_out", stem: "a_changed_chunk_plan_is_refused_on_resume_and_walked_out" }),
    };
    SabotageRefusalStateRunShapeChanged => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_run_shape_changed",
        what: "RIVET_STATE_RUN_SHAPE_CHANGED: an unfinished range-chunk run and a run under another `compression`; restoring the setting and `state reset-chunks` deliver, `state reset` leaves the refusal",
        codes: &[codes::STATE_RUN_SHAPE_CHANGED],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_changed_run_shape_is_refused_on_resume_and_walked_out", stem: "a_changed_run_shape_is_refused_on_resume_and_walked_out" }),
    };
    SabotageRefusalStateChunkWindowsBroken => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_chunk_windows_broken",
        what: "RIVET_STATE_CHUNK_WINDOWS_BROKEN: an unfinished range-chunk run whose stored windows overlap, and a run; `state reset-chunks` delivers, `state reset` leaves the refusal",
        codes: &[codes::STATE_CHUNK_WINDOWS_BROKEN],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "broken_chunk_windows_are_refused_on_resume_and_walked_out", stem: "broken_chunk_windows_are_refused_on_resume_and_walked_out" }),
    };
    SabotageRefusalStateKeysetSequentialAnchorUnfinished => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_keyset_sequential_anchor_unfinished",
        what: "RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED: an unfinished sequential keyset-incremental run and the export now runs with `parallel: 2`; `parallel: 1` delivers, `state reset-chunks` leaves the refusal",
        codes: &[codes::STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out", stem: "an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateSchemaNewer => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_schema_newer",
        what: "RIVET_STATE_SCHEMA_NEWER: a state database at a schema newer than the binary; a state database it created delivers, `state reset` on the newer one leaves the refusal",
        codes: &[codes::STATE_SCHEMA_NEWER],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_newer_state_schema_is_refused_and_walked_out", stem: "a_newer_state_schema_is_refused_and_walked_out" }),
    };
    SabotageCorruptManifestTruncated => {
        matrix: Sabotage,
        id: "corrupt_manifest_truncated",
        what: "manifest.json cut in half: `validate` fails twice (exit 3) naming RIVET_VERIFY_MANIFEST_INCONSISTENT, the next run delivers and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_sees_a_truncated_manifest", stem: "validate_sees_a_truncated_manifest" }),
    };
    SabotageCorruptManifestNotJson => {
        matrix: Sabotage,
        id: "corrupt_manifest_not_json",
        what: "manifest.json replaced by text that is not JSON: `validate` fails naming RIVET_VERIFY_MANIFEST_INCONSISTENT, the next run delivers",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_sees_a_manifest_that_is_not_json", stem: "validate_sees_a_manifest_that_is_not_json" }),
    };
    SabotageCorruptManifestDropsAPart => {
        matrix: Sabotage,
        id: "corrupt_manifest_drops_a_part",
        what: "manifest.json with its last part removed from the list: `validate` fails naming a RIVET_VERIFY finding, the next run delivers",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_sees_a_manifest_that_drops_a_part", stem: "validate_sees_a_manifest_that_drops_a_part" }),
    };
    SabotageCorruptManifestNamesAGhostPart => {
        matrix: Sabotage,
        id: "corrupt_manifest_names_a_ghost_part",
        what: "manifest.json naming a part that is not in the destination: `validate` fails naming a RIVET_VERIFY finding, the next run delivers",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_sees_a_manifest_naming_a_part_that_is_not_there", stem: "validate_sees_a_manifest_naming_a_part_that_is_not_there" }),
    };
    SabotageCorruptSuccessWithoutManifest => {
        matrix: Sabotage,
        id: "corrupt_success_without_manifest",
        what: "`_SUCCESS` and the parts present, manifest.json removed: `validate` does not exit 0",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_fails_on_a_marker_without_a_manifest", stem: "validate_fails_on_a_marker_without_a_manifest" }),
    };
    SabotageCorruptManifestWithoutSuccess => {
        matrix: Sabotage,
        id: "corrupt_manifest_without_success",
        what: "manifest.json present, `_SUCCESS` removed: the next run delivers and writes the marker again",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_run_restores_a_removed_success_marker", stem: "a_run_restores_a_removed_success_marker" }),
    };
    SabotageCorruptPartTruncated => {
        matrix: Sabotage,
        id: "corrupt_part_truncated",
        what: "a part cut in half: `validate` fails naming RIVET_VERIFY_PART_SIZE_MISMATCH, the next run delivers",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_sees_a_truncated_part", stem: "validate_sees_a_truncated_part" }),
    };
    SabotageCorruptPartReplaced => {
        matrix: Sabotage,
        id: "corrupt_part_replaced",
        what: "a part replaced by the bytes of its sibling: `validate` fails naming a RIVET_VERIFY finding, the next run delivers",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_sees_a_part_replaced_by_its_sibling", stem: "validate_sees_a_part_replaced_by_its_sibling" }),
    };
    SabotageCorruptPartRemoved => {
        matrix: Sabotage,
        id: "corrupt_part_removed",
        what: "a part deleted: `validate` fails naming a RIVET_VERIFY finding; the next full or non-resume chunked run delivers it again, incremental and keyset_incremental do not (docs/semantics.md, Known non-guarantees)",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_sees_a_removed_part", stem: "validate_sees_a_removed_part" }),
    };
    SabotageCorruptPrefixRemoved => {
        matrix: Sabotage,
        id: "corrupt_prefix_removed",
        what: "the whole prefix of a recorded delivery removed (parts, manifest and `_SUCCESS`): `validate` fails naming RIVET_VERIFY_DELIVERY_ABSENT, the next run delivers",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_fails_on_a_removed_prefix_of_a_recorded_delivery", stem: "validate_fails_on_a_removed_prefix_of_a_recorded_delivery" }),
    };
    SabotageCorruptChunkTaskMarkedCompleted => {
        matrix: Sabotage,
        id: "corrupt_chunk_task_marked_completed",
        what: "an unfinished range-chunk run whose pending task is marked `completed` in chunk_task: the resume delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_a_task_marked_completed_delivers_or_refuses", stem: "a_resume_over_a_task_marked_completed_delivers_or_refuses" }),
    };
    SabotageCorruptChunkTaskBounds => {
        matrix: Sabotage,
        id: "corrupt_chunk_task_bounds",
        what: "an unfinished range-chunk run whose pending task has a lowered upper bound (a hole between two tasks): the resume delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_edited_task_bounds_delivers_or_refuses", stem: "a_resume_over_edited_task_bounds_delivers_or_refuses" }),
    };
    SabotageCorruptChunkTasksDeleted => {
        matrix: Sabotage,
        id: "corrupt_chunk_tasks_deleted",
        what: "an unfinished range-chunk run whose chunk_task rows are deleted, chunk_run kept: the resume delivers the source or refuses (a run that committed no part is planned again over the source's key span)",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_deleted_tasks_delivers_or_refuses", stem: "a_resume_over_deleted_tasks_delivers_or_refuses" }),
    };
    SabotageCorruptChunkRunDeleted => {
        matrix: Sabotage,
        id: "corrupt_chunk_run_deleted",
        what: "an unfinished range-chunk run whose chunk_run row is deleted, tasks kept: the next run delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_a_deleted_chunk_run_delivers_or_refuses", stem: "a_resume_over_a_deleted_chunk_run_delivers_or_refuses" }),
    };
    SabotageCorruptChunkRunMarkedCompleted => {
        matrix: Sabotage,
        id: "corrupt_chunk_run_marked_completed",
        what: "an unfinished range-chunk run whose chunk_run row is marked `completed`: the next run delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses", stem: "a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses" }),
    };
    SabotageCorruptChunkPlanFingerprint => {
        matrix: Sabotage,
        id: "corrupt_chunk_plan_fingerprint",
        what: "an unfinished range-chunk run whose stored plan fingerprint is edited: the resume delivers the source, or is refused by code naming `rivet state reset-chunks`, which then delivers it",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out", stem: "an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out" }),
    };
    SabotageCorruptCommittedPartTruncated => {
        matrix: Sabotage,
        id: "corrupt_committed_part_truncated",
        what: "a part an unfinished range-chunk run committed, cut in half before the resume: the resume delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_a_truncated_committed_part_delivers_or_refuses", stem: "a_resume_over_a_truncated_committed_part_delivers_or_refuses" }),
    };
    SabotageCorruptCommittedPartRemoved => {
        matrix: Sabotage,
        id: "corrupt_committed_part_removed",
        what: "a part an unfinished range-chunk run committed, deleted before the resume: the resume delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_a_removed_committed_part_delivers_or_refuses", stem: "a_resume_over_a_removed_committed_part_delivers_or_refuses" }),
    };
    SabotageCorruptDeclaredChunkUnlogged => {
        matrix: Sabotage,
        id: "corrupt_declared_chunk_unlogged",
        what: "a failed range-chunk run leaves a manifest declaring its committed chunks and the `file_log` row of one is gone before the resume: the resume reads that chunk again, delivers the source and leaves no superseded part in the prefix",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source", stem: "a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source" }),
    };
    SabotageCorruptCommittedPartReplaced => {
        matrix: Sabotage,
        id: "corrupt_committed_part_replaced",
        what: "a part an unfinished range-chunk run committed, replaced by its sibling's bytes before the resume: the resume delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_a_replaced_committed_part_delivers_or_refuses", stem: "a_resume_over_a_replaced_committed_part_delivers_or_refuses" }),
    };
    SabotageCorruptCommittedPartReplacedAtItsSize => {
        matrix: Sabotage,
        id: "corrupt_committed_part_replaced_at_its_size",
        what: "under `verify: content`, an unfinished range-chunk run whose first committed part is replaced by its sibling's rows at exactly its own size: `--resume` reads the part back, finds keys outside its chunk and reads the chunk again",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers", stem: "a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers" }),
    };
    SabotageCorruptCursorMovedBack => {
        matrix: Sabotage,
        id: "corrupt_cursor_moved_back",
        what: "the stored incremental cursor moved back: the run delivers the source or refuses",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_cursor_moved_back_delivers_or_refuses", stem: "a_cursor_moved_back_delivers_or_refuses" }),
    };
    SabotageCorruptCursorMovedForward => {
        matrix: Sabotage,
        id: "corrupt_cursor_moved_forward",
        what: "the stored incremental cursor moved forward past rows the export never delivered: the run delivers the source, or is refused by code naming `rivet state reset`, which then delivers it",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out", stem: "a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out" }),
    };
    SabotageCorruptCursorWrongType => {
        matrix: Sabotage,
        id: "corrupt_cursor_wrong_type",
        what: "the stored incremental cursor replaced by a value of another type: the run delivers the source, or is refused by code naming `rivet state reset`, which then delivers it",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out", stem: "a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out" }),
    };
    SabotageRefusalSourceCursorFinerThanMicrosecond => {
        matrix: Sabotage,
        id: "refusal_source_cursor_finer_than_microsecond",
        what: "RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND: an incremental cursor on a column finer than a microsecond",
        codes: &[codes::SOURCE_CURSOR_FINER_THAN_MICROSECOND],
        body: Body::External(External { file: "tests/live/live_source_refusals.rs", test: "a_cursor_finer_than_a_microsecond_is_refused_and_walked_out" }),
    };
    SabotageRefusalSourceCdcForeignCheckpoint => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_cdc_foreign_checkpoint",
        what: "RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT: a checkpoint written against another server or stream. A PostgreSQL slot and a MongoDB resume token belong to their server and the checkpoint keeps no server identity, so there is nothing to refuse: those cells check that it names none and that the stream goes on from it",
        codes: &[codes::SOURCE_CDC_FOREIGN_CHECKPOINT],
        needs: CDC,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_operator_contract.rs", body: "a_checkpoint_of_another_server_is_refused_or_names_no_server", stem: "a_checkpoint_of_another_server_is_refused_or_names_no_server" }),
    };
    SabotageRefusalSourceCdcLogGap => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_cdc_log_gap",
        what: "RIVET_SOURCE_CDC_LOG_GAP: an Oracle checkpoint older than the redo the server still holds; the re-baseline delivers the source",
        codes: &[codes::SOURCE_CDC_LOG_GAP],
        body: Body::External(External { file: "tests/live/live_operator_contract.rs", test: "a_checkpoint_past_the_retained_redo_is_refused_by_code_oracle" }),
    };
    SabotageRefusalSourceCdcUndecodable => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_cdc_undecodable",
        what: "RIVET_SOURCE_CDC_UNDECODABLE: a change the stream cannot decode. The MySQL cell is a backlog the stream cannot name (rows logged under `binlog_row_metadata = MINIMAL` and reordered since); the Oracle column is the cell of the row it cites",
        codes: &[codes::SOURCE_CDC_UNDECODABLE],
        body: Body::External(External { file: "tests/live/live_operator_contract.rs", test: "a_nameless_backlog_is_refused_by_code_mysql" }),
    };
    SabotageRefusalSourceCdcUndecodableAfterAnAlter => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_cdc_undecodable_after_an_alter",
        what: "RIVET_SOURCE_CDC_UNDECODABLE: a change the stream cannot decode, the scenario of refusal_source_cdc_undecodable. The Oracle cell is a change written before an ALTER of its table, which the stream cannot decode against the table as it is now; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_CDC_UNDECODABLE],
        body: Body::External(External { file: "tests/live/live_operator_contract.rs", test: "a_change_older_than_an_alter_is_refused_by_code_oracle" }),
    };
    SabotageRefusalSourceCdcCellUnsupported => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_cdc_cell_unsupported",
        what: "RIVET_SOURCE_CDC_CELL_UNSUPPORTED: a captured cell of a type the stream cannot carry",
        codes: &[codes::SOURCE_CDC_CELL_UNSUPPORTED],
        body: Body::External(External { file: "tests/live/live_operator_contract.rs", test: "a_cell_the_stream_cannot_carry_is_refused_by_code_postgres" }),
    };
    SabotageRefusalSourceValueUnrepresentable => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_value_unrepresentable",
        what: "RIVET_SOURCE_VALUE_UNREPRESENTABLE: a source value the output type cannot hold. The PostgreSQL cell reads it with no declared type: refused twice, and casting it in the query or declaring it `text` delivers; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External { file: "tests/live/live_operator_contract.rs", test: "an_unrepresentable_value_is_refused_by_code_postgres" }),
    };
    SabotageRefusalSourceValueUnrepresentableUnderADeclaredType => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_value_unrepresentable_under_a_declared_type",
        what: "RIVET_SOURCE_VALUE_UNREPRESENTABLE: a source value the output type cannot hold, the scenario of refusal_source_value_unrepresentable. The MySQL cell is a value the type declared under `columns:` cannot hold: refused twice, and declaring a type that holds it or removing the declaration delivers; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External { file: "tests/live/live_operator_contract.rs", test: "an_unrepresentable_value_is_refused_by_code_mysql" }),
    };
    SabotageRefusalSourceValueUnrepresentablePastTheNanosecondRangeOfEachTemporalType => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_value_unrepresentable_past_the_nanosecond_range_of_each_temporal_type",
        what: "RIVET_SOURCE_VALUE_UNREPRESENTABLE: a source value the output type cannot hold, the scenario of refusal_source_value_unrepresentable. The SQL Server cell is each temporal type under a `timestamp_ns` declaration, with a value past 1677-09-21..2262-04-11: refused before any part is written, never written as NULL, and `text`, `timestamp` or a CAST in the query delivers; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External { file: "tests/live/live_mssql_ns_override.rs", test: "a_value_past_the_nanosecond_range_is_refused_and_never_written_as_null_mssql" }),
    };
    SabotageRefusalSourceValueUnrepresentableForATextWithNoUtf8Form => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_value_unrepresentable_for_a_text_with_no_utf8_form",
        what: "RIVET_SOURCE_VALUE_UNREPRESENTABLE: a source value the output type cannot hold, the scenario of refusal_source_value_unrepresentable. The SQL Server cell is a text that is not valid in its own encoding (half of a surrogate pair, a code page's unused bytes) in each wire type that can hold one: refused twice by the name of its column, and the cast to varbinary the text names delivers the server's bytes; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External { file: "tests/live/live_mssql_ns_override.rs", test: "a_text_with_no_utf8_form_is_refused_by_the_name_of_its_column" }),
    };
    SabotageRefusalSourceCdcCellUnsupportedForATextWithNoUtf8Form => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_cdc_cell_unsupported_for_a_text_with_no_utf8_form",
        what: "RIVET_SOURCE_CDC_CELL_UNSUPPORTED: a captured cell of a type the stream cannot carry, the scenario of refusal_source_cdc_cell_unsupported. The SQL Server cell is a captured nvarchar with half of a surrogate pair: refused twice by the name of its column, still refused once the value is corrected at the source, and the re-baseline recipe as printed delivers; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_CDC_CELL_UNSUPPORTED],
        body: Body::External(External { file: "tests/live/live_mssql_ns_override.rs", test: "a_captured_text_with_no_utf8_form_is_refused_until_the_stream_is_rebaselined" }),
    };
    SabotageRefusalSourceValueUnrepresentableForADocumentWithABrokenText => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_value_unrepresentable_for_a_document_with_a_broken_text",
        what: "RIVET_SOURCE_VALUE_UNREPRESENTABLE: a source value the output type cannot hold, the scenario of refusal_source_value_unrepresentable. The MongoDB cell is a document with a string that is not UTF-8, at the top and inside a list, read whole, by pages and by ranges: refused twice by its field and by the `_id` of its document, and the view the text names and the corrected document each deliver; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External { file: "tests/live/live_mongo.rs", test: "a_document_with_a_text_that_is_not_utf8_is_refused_by_its_field" }),
    };
    SabotageRefusalSourceCdcCellUnsupportedForHalfOfASurrogatePair => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_cdc_cell_unsupported_for_half_of_a_surrogate_pair",
        what: "RIVET_SOURCE_CDC_CELL_UNSUPPORTED: a captured cell of a type the stream cannot carry, the scenario of refusal_source_cdc_cell_unsupported. The Oracle cell is a captured NVARCHAR2 with half of a surrogate pair: refused twice by the name of its column and never delivered with a replaced character, still refused once the value is corrected at the source, and the re-baseline recipe as printed delivers; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_CDC_CELL_UNSUPPORTED],
        body: Body::External(External { file: "tests/live/live_cdc_oracledb.rs", test: "oracle_cdc_half_of_a_surrogate_pair_is_refused_until_the_stream_is_rebaselined" }),
    };
    SabotageRefusalSourceCdcCellUnsupportedForADocumentWithABrokenText => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_cdc_cell_unsupported_for_a_document_with_a_broken_text",
        what: "RIVET_SOURCE_CDC_CELL_UNSUPPORTED: a captured cell of a type the stream cannot carry, the scenario of refusal_source_cdc_cell_unsupported. The MongoDB cell is a captured document with a string that is not UTF-8: refused twice by its field and by the `_id` of its document, still refused once the document is corrected at the source, and the re-baseline recipe as printed delivers; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_CDC_CELL_UNSUPPORTED],
        body: Body::External(External { file: "tests/live/live_cdc_mongo.rs", test: "a_captured_document_with_a_text_that_is_not_utf8_is_refused_until_the_stream_is_rebaselined" }),
    };
    SabotageRefusalSourceValueUnrepresentablePastTheNanosecondRangeOfOneColumn => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_source_value_unrepresentable_past_the_nanosecond_range_of_one_column",
        what: "RIVET_SOURCE_VALUE_UNREPRESENTABLE: a source value the output type cannot hold, the scenario of refusal_source_value_unrepresentable. The Oracle cell is one TIMESTAMP(9) column under a `timestamp_ns` declaration, with a value past Arrow's nanosecond range: refused before any part is written, and `text`, `timestamp` or a CAST in the query delivers; each other column is the cell of the row it cites",
        codes: &[codes::SOURCE_VALUE_UNREPRESENTABLE],
        body: Body::External(External { file: "tests/live/live_oracle.rs", test: "a_value_past_the_nanosecond_range_under_the_override_is_refused_by_code_oracle" }),
    };
    SabotageRefusalSourceProbeUnreadable => {
        matrix: Sabotage,
        id: "refusal_source_probe_unreadable",
        what: "RIVET_SOURCE_PROBE_UNREADABLE: a chunk, page or partition key of a type the min/max probe cannot read",
        codes: &[codes::SOURCE_PROBE_UNREADABLE],
        body: Body::External(External { file: "tests/live/live_source_refusals.rs", test: "a_key_the_probe_cannot_read_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateChunkRunOwnerUnknown => {
        matrix: Sabotage,
        id: "refusal_state_chunk_run_owner_unknown",
        what: "RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN: an unfinished chunk run a rivet that recorded no source left, under a name two sources share; the state is written by the pinned v0.31.0 (`RIVET_MIGRATION_CARRIER_BIN`), `state reset-chunks` delivers and `state reset` does not lift it",
        codes: &[codes::STATE_CHUNK_RUN_OWNER_UNKNOWN],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_sabotage.rs",
            body: "an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out",
            stem: "an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out",
        }),
    };
    SabotageRefusalStateChunkRunSuperseded => {
        matrix: Sabotage,
        id: "refusal_state_chunk_run_superseded",
        what: "RIVET_STATE_CHUNK_RUN_SUPERSEDED: an unfinished chunk run of rivet 0.31 or earlier with a finished run after it; the state is written by the pinned v0.31.0 (`RIVET_MIGRATION_CARRIER_BIN`), `state reset-chunks` delivers and `state reset` does not lift it",
        codes: &[codes::STATE_CHUNK_RUN_SUPERSEDED],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_sabotage.rs",
            body: "an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out",
            stem: "an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out",
        }),
    };
    SabotageRefusalDestRelativePathMoved => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_dest_relative_path_moved",
        what: "RIVET_DEST_RELATIVE_PATH_MOVED: a relative local `destination.path` whose place under the working directory (where a release before 0.32 wrote) alone holds the export's files; moving them beside the config delivers, and `validate` meets the same refusal",
        codes: &[codes::DEST_RELATIVE_PATH_MOVED],
        body: Body::External(External { file: "tests/live/live_destination_parity.rs", test: "a_relative_path_moved_by_upgrading_the_pinned_release_is_refused_until_the_files_follow" }),
    };
    SabotageRefusalLoadValueOutOfTargetRange => {
        matrix: Sabotage,
        id: "refusal_load_value_out_of_target_range",
        what: "RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE: a value the warehouse type cannot hold",
        codes: &[codes::LOAD_VALUE_OUT_OF_TARGET_RANGE],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_load_of_a_null_list_is_refused_and_walked_out" }),
    };
    SabotageRefusalLoadAdoptionColumnMismatch => {
        matrix: Sabotage,
        id: "refusal_load_adoption_column_mismatch",
        what: "RIVET_LOAD_ADOPTION_COLUMN_MISMATCH: an adopted warehouse table missing the export's new columns",
        codes: &[codes::LOAD_ADOPTION_COLUMN_MISMATCH],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_change_log_over_a_table_without_a_new_column_is_refused_and_walked_out" }),
    };
    SabotageSourceColumnReplacedIncremental => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "source_column_replaced__incremental",
        what: "RIVET_RUN_COLUMN_REPLACED into ClickHouse: between two runs of an incremental export, two columns exchange their names, and later one is dropped and added again under its name, at once and with a run in between: `check` and `run` are refused before a row is read, exit 4, another run leaves the refusal; `rivet state reset` delivers every row under the names of now, and `rivet state accept` goes on with the older rows as they are",
        codes: &[codes::RUN_COLUMN_REPLACED],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_changed_columns.rs", body: "a_replaced_column_stops_an_incremental_export", stem: "a_replaced_column_stops_an_incremental_export" }),
    };
    SabotageSourceColumnReplacedKeyset => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "source_column_replaced__keyset_incremental",
        what: "RIVET_RUN_COLUMN_REPLACED into ClickHouse: between two runs of a `keyset_incremental` export, two columns exchange their names, and later one is dropped and added again under its name, at once and with a run in between: `check` and `run` are refused before a row is read, exit 4, another run leaves the refusal; `rivet state reset` delivers every row under the names of now, and `rivet state accept` goes on with the older rows as they are",
        codes: &[codes::RUN_COLUMN_REPLACED],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_changed_columns.rs", body: "a_replaced_column_stops_a_keyset_export", stem: "a_replaced_column_stops_a_keyset_export" }),
    };
    SabotageSourceColumnReplacedPartitioned => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "source_column_replaced__partitioned",
        what: "RIVET_RUN_COLUMN_REPLACED on a `partition_by` incremental export: a column is dropped, a run delivers rows, and the column is added again under its name: the run is refused, exit 4, and names only `rivet state reset` of the declared export, because the progress of a partition cannot be accepted; the run after it delivers every partition",
        codes: &[codes::RUN_COLUMN_REPLACED],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_changed_columns.rs", body: "a_replaced_column_stops_a_partitioned_export", stem: "a_replaced_column_stops_a_partitioned_export" }),
    };
    ContractSourceViewMadeAnew => {
        matrix: OperatorContract,
        id: "source_view_made_anew",
        what: "2027-01-01 finding: the view an incremental export reads is made anew with a column left out, with one put between the others, and with two in another order (not on MySQL, which does not tell a view from a table without one more question): every run goes on and no manifest names a renamed column",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_changed_columns.rs", body: "a_view_made_anew_is_read_on", stem: "a_view_made_anew_is_read_on" }),
    };
    ContractSourceColumnChangedIncremental => {
        matrix: OperatorContract,
        id: "source_column_changed__incremental",
        what: "2027-01-01 finding: between two runs of an incremental export loaded into ClickHouse, a column is added with a default and a later one is renamed: every older row has the default's value, and its values under the new name where the server numbers columns (PostgreSQL, SQL Server); MySQL and Oracle name both columns in a warning, and the older rows are NULL under the new name until `rivet state reset`",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_changed_columns.rs", body: "a_changed_column_keeps_the_rows_of_an_incremental_export", stem: "a_changed_column_keeps_the_rows_of_an_incremental_export" }),
    };
    ContractSourceColumnChangedKeyset => {
        matrix: OperatorContract,
        id: "source_column_changed__keyset_incremental",
        what: "2027-01-01 finding: between two runs of a `keyset_incremental` export loaded into ClickHouse, a column is added with a default and a later one is renamed: every older row has the default's value, and its values under the new name where the server numbers columns (PostgreSQL, SQL Server); MySQL and Oracle name both columns in a warning, and the older rows are NULL under the new name until `rivet state reset`",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_changed_columns.rs", body: "a_changed_column_keeps_the_rows_of_a_keyset_export", stem: "a_changed_column_keeps_the_rows_of_a_keyset_export" }),
    };
    SabotageWarehouseColumnLostIncremental => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_column_lost__incremental",
        what: "RIVET_LOAD_ADOPTION_COLUMN_MISMATCH into ClickHouse: a column of the change log of an incremental export is renamed by hand, then dropped, after two loads filled it: two loads are refused, exit 5, and write nothing, another run leaves the refusal; its name given back loads every value, the column added by hand loads with NULL in the rows from before, and the whole table delivered again has every value, for the next round too",
        codes: &[codes::LOAD_ADOPTION_COLUMN_MISMATCH],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_column.rs", body: "a_lost_column_stops_an_incremental_load", stem: "a_lost_column_stops_an_incremental_load" }),
    };
    SabotageWarehouseColumnLostKeyset => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_column_lost__keyset_incremental",
        what: "RIVET_LOAD_ADOPTION_COLUMN_MISMATCH into ClickHouse: a column of the change log of a `keyset_incremental` export is renamed by hand, then dropped, after two loads filled it: two loads are refused, exit 5, and write nothing, another run leaves the refusal; its name given back loads every value, the column added by hand loads with NULL in the rows from before, and the whole table delivered again has every value, for the next round too",
        codes: &[codes::LOAD_ADOPTION_COLUMN_MISMATCH],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_column.rs", body: "a_lost_column_stops_a_keyset_load", stem: "a_lost_column_stops_a_keyset_load" }),
    };
    SabotageWarehouseColumnLostResume => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_column_lost__resume",
        what: "RIVET_LOAD_ADOPTION_COLUMN_MISMATCH into ClickHouse: a column of the change log of a MongoDB `resume: true` export is renamed by hand, then dropped, after two loads filled it: two loads are refused, exit 5, and write nothing, another run leaves the refusal; its name given back loads every value, the column added by hand loads with NULL in the rows from before, and the whole table delivered again has every value, for the next round too",
        codes: &[codes::LOAD_ADOPTION_COLUMN_MISMATCH],
        body: Body::External(External { file: "tests/live/live_load_lost_column.rs", test: "a_lost_column_stops_a_resume_load" }),
    };
    SabotageWarehouseColumnLostCdc => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_column_lost__cdc",
        what: "RIVET_LOAD_ADOPTION_COLUMN_MISMATCH into ClickHouse: a column of the change log of a change stream is renamed by hand, then dropped, after two loads filled it: two loads are refused, exit 5, and write nothing, another run leaves the refusal; its name given back loads every value, the column added by hand loads with NULL in the rows from before, and the whole table delivered again has every value, for the next round too",
        codes: &[codes::LOAD_ADOPTION_COLUMN_MISMATCH],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_column.rs", body: "a_lost_column_stops_a_stream_load", stem: "a_lost_column_stops_a_stream_load" }),
    };
    SabotageSourceKeyRenamedIncremental => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "source_key_renamed__incremental",
        what: "RIVET_LOAD_TARGET_OBJECT_CONFLICT into ClickHouse: the key column of an incremental export, which is its cursor too, is renamed in the source and in the config after two loads, `state reset` has the whole table read again: two loads are refused, exit 5, and write nothing, another run leaves the refusal, and the whole table delivered again has each source row once, for the next round too",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_renamed_key.rs", body: "a_renamed_key_stops_an_incremental_load", stem: "a_renamed_key_stops_an_incremental_load" }),
    };
    SabotageSourceKeyRenamedKeyset => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "source_key_renamed__keyset_incremental",
        what: "RIVET_LOAD_TARGET_OBJECT_CONFLICT into ClickHouse: the key column of a `keyset_incremental` export is renamed in the source and in the config after two loads, `state reset` has the whole table read again: two loads are refused, exit 5, and write nothing, another run leaves the refusal, and the whole table delivered again has each source row once, for the next round too",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_renamed_key.rs", body: "a_renamed_key_stops_a_keyset_load", stem: "a_renamed_key_stops_a_keyset_load" }),
    };
    SabotageSourceKeyRenamedBesideCursor => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "source_key_renamed__incremental_other_cursor",
        what: "RIVET_LOAD_TARGET_OBJECT_CONFLICT into ClickHouse: the key column of an incremental export, which is not its cursor, is renamed in the source and in the config after two loads: two loads are refused, exit 5, and write nothing, another run leaves the refusal, and the whole table delivered again has each source row once, for the next round too",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_renamed_key.rs", body: "a_renamed_key_beside_the_cursor_stops_the_load", stem: "a_renamed_key_beside_the_cursor_stops_the_load" }),
    };
    SabotageLoadKeyOlderRowsLack => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "load_key_without_values__loaded_rows",
        what: "RIVET_LOAD_TARGET_OBJECT_CONFLICT into ClickHouse: a column is added to the source of an incremental export after two loads, loaded once more, and then named as the key while the older rows have no value in it: two loads are refused, exit 5, and write nothing, another run leaves the refusal, and the column filled and the whole table delivered again has each source row once, for the next round too",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_renamed_key.rs", body: "a_key_older_rows_lack_stops_the_load", stem: "a_key_older_rows_lack_stops_the_load" }),
    };
    SabotageLoadKeyWaitingRunLacks => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "load_key_without_values__waiting_run",
        what: "RIVET_LOAD_TARGET_OBJECT_CONFLICT into ClickHouse: a run of an incremental export that no load has taken read a column empty, and the column is then named as the key: two loads are refused, exit 5, and write nothing, another run leaves the refusal, and the column filled and the whole table delivered again has each source row once, for the next round too",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_renamed_key.rs", body: "a_key_a_waiting_run_lacks_stops_the_load", stem: "a_key_a_waiting_run_lacks_stops_the_load" }),
    };
    SabotageWarehouseTableDroppedIncremental => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_table_dropped__incremental",
        what: "RIVET_LOAD_TARGET_MISSING into ClickHouse: the table and change log of an incremental export were dropped and the staged files of its loaded runs are gone; a load with nothing new and two loads of the next run are refused, exit 5, and create nothing, another run leaves the refusal, and `rivet state reset`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_MISSING],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "an_incremental_load_over_a_dropped_table", stem: "an_incremental_load_over_a_dropped_table" }),
    };
    SabotageStateOlderCopyIncremental => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "state_put_back_from_an_older_copy__incremental",
        what: "the state of an incremental export is put back as it was after the first run and before its load, which removed that run's files: the load refuses the table it does not remember, with the table dropped it refuses to load the later rows alone (RIVET_LOAD_TARGET_MISSING), another run leaves the refusal, and `rivet state reset`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS, codes::LOAD_TARGET_MISSING],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "an_incremental_load_after_an_older_state", stem: "an_incremental_load_after_an_older_state" }),
    };
    SabotageStateOlderCopyKeysetIncremental => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "state_put_back_from_an_older_copy__keyset_incremental",
        what: "the state of a `keyset_incremental` export is put back as it was after the first run and before its load, which removed that run's files: the load refuses the table it does not remember, with the table dropped it refuses to load the later rows alone (RIVET_LOAD_TARGET_MISSING), another run leaves the refusal, and `rivet state reset`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS, codes::LOAD_TARGET_MISSING],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "a_keyset_incremental_load_after_an_older_state", stem: "a_keyset_incremental_load_after_an_older_state" }),
    };
    SabotageStateOlderCopyResume => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "state_put_back_from_an_older_copy__resume",
        what: "the state of a MongoDB `resume: true` export is put back as it was after the first run and before its load, which removed that run's files: the load refuses the table it does not remember, with the table dropped it refuses to load the later rows alone (RIVET_LOAD_TARGET_MISSING), another run leaves the refusal, and `rivet state reset`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS, codes::LOAD_TARGET_MISSING],
        body: Body::External(External { file: "tests/live/live_load_missing_table.rs", test: "a_resume_load_after_an_older_state" }),
    };
    SabotageWarehouseTableDroppedKeysetIncremental => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_table_dropped__keyset_incremental",
        what: "RIVET_LOAD_TARGET_MISSING into ClickHouse: the table and change log of a `keyset_incremental` export were dropped and the staged files of its loaded runs are gone; a load with nothing new and two loads of the next run, which stopped after its first page and was resumed, are refused, exit 5, and create nothing, another run leaves the refusal, and `rivet state reset`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_MISSING],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "a_keyset_incremental_load_over_a_dropped_table", stem: "a_keyset_incremental_load_over_a_dropped_table" }),
    };
    SabotageWarehouseTableDroppedKeysetParallel => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_table_dropped__keyset_parallel",
        what: "RIVET_LOAD_TARGET_MISSING into ClickHouse: the table and change log of a `keyset_incremental` export with `parallel: 3` were dropped and the staged files of its loaded runs are gone; a load with nothing new and two loads of the next run are refused, exit 5, and create nothing, another run leaves the refusal, and `rivet state reset`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_MISSING],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "a_parallel_keyset_load_over_a_dropped_table", stem: "a_parallel_keyset_load_over_a_dropped_table" }),
    };
    SabotageWarehouseTableDroppedResume => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_table_dropped__resume",
        what: "RIVET_LOAD_TARGET_MISSING into ClickHouse: the table and change log of a MongoDB `resume: true` export were dropped and the staged files of its loaded runs are gone; a load with nothing new and two loads of the next run are refused, exit 5, and create nothing, another run leaves the refusal, and `rivet state reset`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_MISSING],
        body: Body::External(External { file: "tests/live/live_load_missing_table.rs", test: "a_resume_load_over_a_dropped_table" }),
    };
    SabotageWarehouseTableDroppedCdc => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_table_dropped__cdc",
        what: "RIVET_LOAD_TARGET_MISSING into ClickHouse: the table and change log of a change stream were dropped and the staged files of its loaded runs are gone; a load with nothing new and two loads of the next run are refused, exit 5, and create nothing, another run leaves the refusal, and a new `destination.prefix`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_MISSING],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "a_stream_load_over_a_dropped_table", stem: "a_stream_load_over_a_dropped_table" }),
    };
    SabotageWarehouseDatabaseChangedIncremental => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_database_changed__incremental",
        what: "RIVET_LOAD_TARGET_MISSING into ClickHouse: `load.database` of an incremental export names another database and the staged files of its loaded runs are gone; the loads there are refused, exit 5, and create nothing, the first database put back loads what is new, and in the new one `rivet state reset`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_MISSING],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "an_incremental_load_into_another_database", stem: "an_incremental_load_into_another_database" }),
    };
    SabotageWarehouseDatabaseChangedResume => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_database_changed__resume",
        what: "RIVET_LOAD_TARGET_MISSING into ClickHouse: `load.database` of a MongoDB `resume: true` export names another database and the staged files of its loaded runs are gone; the loads there are refused, exit 5, and create nothing, the first database put back loads what is new, and in the new one `rivet state reset`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_MISSING],
        body: Body::External(External { file: "tests/live/live_load_missing_table.rs", test: "a_resume_load_into_another_database" }),
    };
    SabotageWarehouseDatabaseChangedCdc => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "warehouse_database_changed__cdc",
        what: "RIVET_LOAD_TARGET_MISSING into ClickHouse: `load.database` of a change stream names another database and the staged files of its loaded runs are gone; the loads there are refused, exit 5, and create nothing, the first database put back loads what is new, and in the new one a new `destination.prefix`, `rivet run`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_MISSING],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "a_stream_load_into_another_database", stem: "a_stream_load_into_another_database" }),
    };
    SabotageWarehouseTableEmptiedIncremental => {
        matrix: Sabotage,
        id: "warehouse_table_emptied__incremental",
        what: "an incremental export whose loaded ClickHouse table was emptied by TRUNCATE: the next load goes on with a warning and holds the new rows only",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "an_incremental_load_over_an_emptied_table", stem: "an_incremental_load_over_an_emptied_table" }),
    };
    SabotageWarehouseTableEmptiedResume => {
        matrix: Sabotage,
        id: "warehouse_table_emptied__resume",
        what: "a MongoDB `resume: true` export whose loaded ClickHouse table was emptied by TRUNCATE: the next load goes on with a warning and holds the new rows only",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_load_missing_table.rs", test: "a_resume_load_over_an_emptied_table" }),
    };
    SabotageWarehouseTableEmptiedCdc => {
        matrix: Sabotage,
        id: "warehouse_table_emptied__cdc",
        what: "a change stream whose loaded ClickHouse table was emptied by TRUNCATE: the next load goes on with a warning and holds the new rows only",
        codes: &[],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "a_stream_load_over_an_emptied_table", stem: "a_stream_load_over_an_emptied_table" }),
    };
    SabotageWarehouseLogOnOneReplicaIncremental => {
        matrix: Sabotage,
        id: "warehouse_log_on_one_replica__incremental",
        what: "RIVET_LOAD_TARGET_OBJECT_CONFLICT into ClickHouse: the change log of an incremental export is a plain table in a `Replicated` database, as an earlier rivet created it, so the other replica holds none of its rows; two loads are refused, exit 5, and write nothing, and the log and its view dropped, `rivet state reset`, `rivet run`, then load deliver the source to both replicas",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_replicated_database.rs", body: "an_incremental_load_over_a_log_on_one_replica", stem: "an_incremental_load_over_a_log_on_one_replica" }),
    };
    SabotageWarehouseLogOnOneReplicaResume => {
        matrix: Sabotage,
        id: "warehouse_log_on_one_replica__resume",
        what: "RIVET_LOAD_TARGET_OBJECT_CONFLICT into ClickHouse: the change log of a MongoDB `resume: true` export is a plain table in a `Replicated` database, as an earlier rivet created it, so the other replica holds none of its rows; two loads are refused, exit 5, and write nothing, and the log and its view dropped, `rivet state reset`, `rivet run`, then load deliver the source to both replicas",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        body: Body::External(External { file: "tests/live/live_load_replicated_database.rs", test: "a_resume_load_over_a_log_on_one_replica" }),
    };
    SabotageWarehouseLogOnOneReplicaCdc => {
        matrix: Sabotage,
        id: "warehouse_log_on_one_replica__cdc",
        what: "RIVET_LOAD_TARGET_OBJECT_CONFLICT into ClickHouse: the change log of a change stream is a plain table in a `Replicated` database, as an earlier rivet created it, so the other replica holds none of its rows; two loads are refused, exit 5, and write nothing, and the log and its view dropped, a new `destination.prefix`, `rivet run`, then load deliver the source to both replicas",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_replicated_database.rs", body: "a_stream_load_over_a_log_on_one_replica", stem: "a_stream_load_over_a_log_on_one_replica" }),
    };
    SabotageFirstLedgerRowLostFull => {
        matrix: Sabotage,
        id: "first_ledger_row_lost__full",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS into ClickHouse: the first load of a full export landed, its ledger row was lost and `cleanup_source` is on; the staged files stay, two loads of the next run are refused, exit 5, naming the load that is not recorded as finished, another run leaves the refusal, and the leftovers dropped, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_ledger_row.rs", body: "a_full_load_whose_first_ledger_row_was_lost", stem: "a_full_load_whose_first_ledger_row_was_lost" }),
    };
    SabotageFirstLedgerRowLostIncremental => {
        matrix: Sabotage,
        id: "first_ledger_row_lost__incremental",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS into ClickHouse: the first load of an incremental export landed, its ledger row was lost and `cleanup_source` is on; the staged files stay, two loads of the next run are refused, exit 5, naming the load that is not recorded as finished, another run leaves the refusal, and the leftovers dropped, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_ledger_row.rs", body: "an_incremental_load_whose_first_ledger_row_was_lost", stem: "an_incremental_load_whose_first_ledger_row_was_lost" }),
    };
    SabotageFirstLedgerRowLostKeysetIncremental => {
        matrix: Sabotage,
        id: "first_ledger_row_lost__keyset_incremental",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS into ClickHouse: the first load of a `keyset_incremental` export landed, its ledger row was lost and `cleanup_source` is on; the staged files stay, two loads of the next run are refused, exit 5, naming the load that is not recorded as finished, another run leaves the refusal, and the leftovers dropped, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_ledger_row.rs", body: "a_keyset_incremental_load_whose_first_ledger_row_was_lost", stem: "a_keyset_incremental_load_whose_first_ledger_row_was_lost" }),
    };
    SabotageFirstLedgerRowLostResume => {
        matrix: Sabotage,
        id: "first_ledger_row_lost__resume",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS into ClickHouse: the first load of a MongoDB `resume: true` export landed, its ledger row was lost and `cleanup_source` is on; the staged files stay, two loads of the next run are refused, exit 5, naming the load that is not recorded as finished, another run leaves the refusal, and the leftovers dropped, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        body: Body::External(External { file: "tests/live/live_load_lost_ledger_row.rs", test: "a_resume_load_whose_first_ledger_row_was_lost" }),
    };
    SabotageFirstLedgerRowLostCdc => {
        matrix: Sabotage,
        id: "first_ledger_row_lost__cdc",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS into ClickHouse: the first load of a change stream landed, its ledger row was lost and `cleanup_source` is on; the staged files stay, two loads of the next run are refused, exit 5, naming the load that is not recorded as finished, another run leaves the refusal, and the leftovers dropped, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_ledger_row.rs", body: "a_stream_load_whose_first_ledger_row_was_lost", stem: "a_stream_load_whose_first_ledger_row_was_lost" }),
    };
    SabotageLoadedRunNotAddedToKeysetIncremental => {
        matrix: Sabotage,
        id: "loaded_run_without_its_end__keyset_incremental",
        what: "a run of a `keyset_incremental` export published its manifest, was stopped before the state recorded its end, and was loaded into ClickHouse: the next run is a run of its own and the load after it delivers the source, on SQLite and PostgreSQL state, with `cleanup_source` off and on",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_ended_run.rs", body: "a_loaded_keyset_incremental_run_is_not_added_to", stem: "a_loaded_keyset_incremental_run_is_not_added_to" }),
    };
    SabotageLoadedRunNotAddedToParallelKeyset => {
        matrix: Sabotage,
        id: "loaded_run_without_its_end__parallel_keyset",
        what: "a run of a `keyset_incremental`, `parallel: 3` export published its manifest, was stopped before the state recorded its end, and was loaded into ClickHouse: the next run is a run of its own and the load after it delivers the source, on SQLite and PostgreSQL state, with `cleanup_source` off and on",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_ended_run.rs", body: "a_loaded_parallel_keyset_run_is_not_added_to", stem: "a_loaded_parallel_keyset_run_is_not_added_to" }),
    };
    SabotageLoadedRunNotAddedToResume => {
        matrix: Sabotage,
        id: "loaded_run_without_its_end__resume",
        what: "a run of a MongoDB `resume: true` export published its manifest, was stopped before the state recorded its end, and was loaded into ClickHouse: the next run is a run of its own and the load after it delivers the source, on SQLite and PostgreSQL state, with `cleanup_source` off and on",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_load_ended_run.rs", test: "a_loaded_resume_run_is_not_added_to" }),
    };
    SabotageLaterLedgerRowLostFull => {
        matrix: Sabotage,
        id: "later_ledger_row_lost__full",
        what: "the third load of a full export into ClickHouse landed, its ledger row was lost and `cleanup_source` is on: the staged files stay and the next load delivers them again, every row served once",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_ledger_row.rs", body: "a_full_load_whose_later_ledger_row_was_lost", stem: "a_full_load_whose_later_ledger_row_was_lost" }),
    };
    SabotageLaterLedgerRowLostIncremental => {
        matrix: Sabotage,
        id: "later_ledger_row_lost__incremental",
        what: "the third load of an incremental export into ClickHouse landed, its ledger row was lost and `cleanup_source` is on: the staged files stay and the next load delivers them again, every row served once",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_ledger_row.rs", body: "an_incremental_load_whose_later_ledger_row_was_lost", stem: "an_incremental_load_whose_later_ledger_row_was_lost" }),
    };
    SabotageLaterLedgerRowLostKeysetIncremental => {
        matrix: Sabotage,
        id: "later_ledger_row_lost__keyset_incremental",
        what: "the third load of a `keyset_incremental` export into ClickHouse landed, its ledger row was lost and `cleanup_source` is on: the staged files stay and the next load delivers them again, every row served once",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_ledger_row.rs", body: "a_keyset_incremental_load_whose_later_ledger_row_was_lost", stem: "a_keyset_incremental_load_whose_later_ledger_row_was_lost" }),
    };
    SabotageLaterLedgerRowLostResume => {
        matrix: Sabotage,
        id: "later_ledger_row_lost__resume",
        what: "the third load of a MongoDB `resume: true` export into ClickHouse landed, its ledger row was lost and `cleanup_source` is on: the staged files stay and the next load delivers them again, every row served once",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_load_lost_ledger_row.rs", test: "a_resume_load_whose_later_ledger_row_was_lost" }),
    };
    SabotageLaterLedgerRowLostCdc => {
        matrix: Sabotage,
        id: "later_ledger_row_lost__cdc",
        what: "the third load of a change stream into ClickHouse landed, its ledger row was lost and `cleanup_source` is on: the staged files stay and the next load delivers them again, every row served once",
        codes: &[],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_lost_ledger_row.rs", body: "a_stream_load_whose_later_ledger_row_was_lost", stem: "a_stream_load_whose_later_ledger_row_was_lost" }),
    };
    SabotageLoadIntoTwoServersFull => {
        matrix: Sabotage,
        id: "load_into_two_servers__full",
        what: "one state loads a full export into two ClickHouse servers, the second one from the second round on: each load delivers what that server has not got, and both serve the source after every round",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_second_server.rs", body: "a_full_load_into_two_servers", stem: "a_full_load_into_two_servers" }),
    };
    SabotageLoadIntoTwoServersIncremental => {
        matrix: Sabotage,
        id: "load_into_two_servers__incremental",
        what: "one state loads an incremental export into two ClickHouse servers, the second one from the second round on: each load delivers what that server has not got, and both serve the source after every round",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_second_server.rs", body: "an_incremental_load_into_two_servers", stem: "an_incremental_load_into_two_servers" }),
    };
    SabotageLoadIntoTwoServersResume => {
        matrix: Sabotage,
        id: "load_into_two_servers__resume",
        what: "one state loads a MongoDB `resume: true` export into two ClickHouse servers, the second one from the second round on: each load delivers what that server has not got, and both serve the source after every round",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_load_second_server.rs", test: "a_resume_load_into_two_servers" }),
    };
    SabotageLoadIntoTwoServersCdc => {
        matrix: Sabotage,
        id: "load_into_two_servers__cdc",
        what: "one state loads a change stream into two ClickHouse servers, the second one from the second round on: each load delivers what that server has not got, and both serve the source after every round",
        codes: &[],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_second_server.rs", body: "a_stream_load_into_two_servers", stem: "a_stream_load_into_two_servers" }),
    };
    SabotageOlderCopyOnAnotherServerFull => {
        matrix: Sabotage,
        id: "older_copy_on_another_server__full",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS into ClickHouse: `load.url` of a full export is changed to a server that holds the table as of an earlier round; two loads are refused, exit 5, naming both servers, another run leaves the refusal, and the table copied again, `rivet state move-target`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_second_server.rs", body: "a_full_load_over_an_older_copy_on_another_server", stem: "a_full_load_over_an_older_copy_on_another_server" }),
    };
    SabotageOlderCopyOnAnotherServerIncremental => {
        matrix: Sabotage,
        id: "older_copy_on_another_server__incremental",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS into ClickHouse: `load.url` of an incremental export is changed to a server that holds the table as of an earlier round; two loads are refused, exit 5, naming both servers, another run leaves the refusal, and the table copied again, `rivet state move-target`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_second_server.rs", body: "an_incremental_load_over_an_older_copy_on_another_server", stem: "an_incremental_load_over_an_older_copy_on_another_server" }),
    };
    SabotageOlderCopyOnAnotherServerResume => {
        matrix: Sabotage,
        id: "older_copy_on_another_server__resume",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS into ClickHouse: `load.url` of a MongoDB `resume: true` export is changed to a server that holds the table as of an earlier round; two loads are refused, exit 5, naming both servers, another run leaves the refusal, and the table copied again, `rivet state move-target`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        body: Body::External(External { file: "tests/live/live_load_second_server.rs", test: "a_resume_load_over_an_older_copy_on_another_server" }),
    };
    SabotageOlderCopyOnAnotherServerCdc => {
        matrix: Sabotage,
        id: "older_copy_on_another_server__cdc",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS into ClickHouse: `load.url` of a change stream is changed to a server that holds the table as of an earlier round; two loads are refused, exit 5, naming both servers, another run leaves the refusal, and the table copied again, `rivet state move-target`, then load deliver the source",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_second_server.rs", body: "a_stream_load_over_an_older_copy_on_another_server", stem: "a_stream_load_over_an_older_copy_on_another_server" }),
    };
    SabotageRefusalLoadTargetNotRivets => {
        matrix: Sabotage,
        id: "refusal_load_target_not_rivets",
        what: "RIVET_LOAD_TARGET_NOT_RIVETS: a warehouse object this state database has no record of loading",
        codes: &[codes::LOAD_TARGET_NOT_RIVETS],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_load_over_someones_table_is_refused_and_walked_out" }),
    };
    SabotageRefusalLoadBufferNotCompacted => {
        matrix: Sabotage,
        id: "refusal_load_buffer_not_compacted",
        what: "RIVET_LOAD_BUFFER_NOT_COMPACTED: a whole-table pass over a base whose buffer still holds older changes",
        codes: &[codes::LOAD_BUFFER_NOT_COMPACTED],
        body: Body::Open("asserted by its code offline (load::tests::the_pre_write_ownership_and_buffer_checks_carry_their_codes); the walk needs a BigQuery base-and-buffer load cell: refuse twice, `rivet compact`, drop the buffer, and one wrong remedy"),
    };
    SabotageRefusalLoadChangelogPartitionChanged => {
        matrix: Sabotage,
        id: "refusal_load_changelog_partition_changed",
        what: "RIVET_LOAD_CHANGELOG_PARTITION_CHANGED: a change log partitioned otherwise than the load declares",
        codes: &[codes::LOAD_CHANGELOG_PARTITION_CHANGED],
        body: Body::Open("asserted by its code offline (load::tests::each_append_stop_carries_its_code); the walk needs a BigQuery load cell: refuse twice, `--rebuild-changelog`, the partition set back, and one wrong remedy"),
    };
    SabotageRefusalLoadColumnUnitChanged => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_load_column_unit_changed",
        what: "RIVET_LOAD_COLUMN_UNIT_CHANGED: a time column recorded for the warehouse at microseconds is now delivered at nanoseconds, or the other way round",
        codes: &[codes::LOAD_COLUMN_UNIT_CHANGED],
        body: Body::External(External { file: "tests/live/live_load_unit_upgrade.rs", test: "mssql_recorded_microseconds_refuse_a_nanosecond_run_bigquery" }),
    };
    SabotageRefusalLoadColumnRespelled => {
        matrix: Sabotage,
        id: "refusal_load_column_respelled",
        what: "RIVET_LOAD_COLUMN_RESPELLED: a source column renamed between runs that are still unloaded",
        codes: &[codes::LOAD_COLUMN_RESPELLED],
        body: Body::Open("asserted by its code offline (live_only_decisions::each_load_glue_stop_carries_its_code); the walk needs a BigQuery load cell over two runs with two spellings and the manual remedy the text describes"),
    };
    SabotageRefusalLoadCompactBaseMissing => {
        matrix: Sabotage,
        id: "refusal_load_compact_base_missing",
        what: "RIVET_LOAD_COMPACT_BASE_MISSING: `rivet compact` over a buffer whose base table does not exist",
        codes: &[codes::LOAD_COMPACT_BASE_MISSING],
        body: Body::Open("asserted by its code offline (compact::tests::each_compact_refusal_carries_its_code); the walk needs a BigQuery compact cell: refuse twice, load the backfill, drop the buffer, and one wrong remedy"),
    };
    SabotageRefusalLoadEmptyRunUnsupported => {
        matrix: Sabotage,
        id: "refusal_load_empty_run_unsupported",
        what: "RIVET_LOAD_EMPTY_RUN_UNSUPPORTED: the newest run of a Snowflake full load exported 0 rows",
        codes: &[codes::LOAD_EMPTY_RUN_UNSUPPORTED],
        body: Body::Open("asserted by its code offline (snowflake::tests::each_snowflake_stop_before_the_copy_carries_its_code); the walk needs a Snowflake load cell: refuse twice, TRUNCATE by hand, and one wrong remedy"),
    };
    SabotageRefusalLoadRebaselineOverChanges => {
        matrix: Sabotage,
        id: "refusal_load_rebaseline_over_changes",
        what: "RIVET_LOAD_REBASELINE_OVER_CHANGES into ClickHouse: a row is deleted at the source and a second CDC baseline is taken under a new `destination.prefix`, while the change log holds only the first baseline; two loads are refused, exit 5, and append nothing, another run leaves the refusal, a load that dies after its append is refused again, and the printed TRUNCATE, then load deliver the source without the deleted row",
        codes: &[codes::LOAD_REBASELINE_OVER_CHANGES],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "a_second_baseline_waits_for_an_emptied_log", stem: "a_second_baseline_waits_for_an_emptied_log" }),
    };
    SabotageSourceKeyChangedCdc => {
        matrix: Sabotage,
        id: "source_key_changed__cdc",
        what: "the PRIMARY KEY of a captured table changes after an UPDATE, between runs that wait for one load and again after a load into ClickHouse: two loads are refused, exit 5, and write nothing, another run leaves the refusal, and with the tables dropped a new `destination.prefix`, `rivet run`, then load deliver the source, for the next round too; before that `load.pk` takes a column in by hand while runs wait: refused the same way until the old key is put back; SQL Server refuses the change of a captured table's key, and MongoDB's `_id` cannot change",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: CDC_LOADED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_missing_table.rs", body: "a_changed_source_key_stops_a_stream_load", stem: "a_changed_source_key_stops_a_stream_load" }),
    };
    SabotageRefusalLoadColumnTypeChangedIncremental => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_load_column_type_changed__incremental",
        what: "RIVET_LOAD_COLUMN_TYPE_CHANGED into ClickHouse: `columns:` declares a column of bytes as text between two runs of an incremental export that wait for one load, then takes it back after a load: two loads are refused, exit 5, and write nothing, another run and a reset under the old prefix leave the refusal, and with the tables dropped a new `destination.prefix`, `rivet state reset`, `rivet run`, then load deliver the source, for the next round too; an integer declared text loads beside the integers",
        codes: &[codes::LOAD_COLUMN_TYPE_CHANGED],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_changed_type.rs", body: "a_changed_column_type_stops_an_incremental_load", stem: "a_changed_column_type_stops_an_incremental_load" }),
    };
    KeysHeldPagingDeliversOrStops => {
        matrix: Chunking,
        id: "a_key_the_server_does_not_hold_stops_the_pages",
        what: "`chunk_by_key` over a table of every `TableShape` (tests/common/shaped.rs) in pages of one row: a key the server enforces over every row delivers them all; one it has switched off, never validated or enforces in a parent table alone, a partial, prefix or expression index, one that holds NULL and the first part of a wider one are refused by RIVET_PLAN_CHUNK_KEY_UNUSABLE, exit 1, and `mode: full` delivers every row",
        codes: &[codes::PLAN_CHUNK_KEY_UNUSABLE],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/server_truth.rs", body: "a_key_the_server_does_not_hold_stops_the_pages", stem: "a_key_the_server_does_not_hold_stops_the_pages" }),
    };
    KeysHeldLoadServesOrStops => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_load_primary_key_missing__unheld",
        what: "RIVET_LOAD_PRIMARY_KEY_MISSING into ClickHouse: an incremental export with no `pk:` over a table of every `TableShape` (tests/common/shaped.rs): a primary key the server enforces over every row merges two cycles without losing a row; over one it has switched off, never validated or enforces in a parent table alone, and over no key, two loads are refused, exit 1, and `pk:` naming the columns that tell the rows apart serves every row",
        codes: &[codes::LOAD_PRIMARY_KEY_MISSING],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/server_truth.rs", body: "a_key_the_server_does_not_hold_stops_the_load", stem: "a_key_the_server_does_not_hold_stops_the_load" }),
    };
    SabotageRefusalLoadColumnTypeChangedCdc => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_load_column_type_changed__cdc",
        what: "RIVET_LOAD_COLUMN_TYPE_CHANGED into ClickHouse: `columns:` declares a column of bytes as text between two runs of a change stream that wait for one load, then takes it back after a load: two loads are refused, exit 5, and write nothing, another run leaves the refusal, and with the tables dropped a new `destination.prefix`, `rivet run`, then load deliver the source, for the next round too; an integer declared text loads beside the integers; MongoDB has one document column, which is text under every type it may declare",
        codes: &[codes::LOAD_COLUMN_TYPE_CHANGED],
        needs: COLUMNS_INTO_CLICKHOUSE,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_load_changed_type.rs", body: "a_changed_column_type_stops_a_stream_load", stem: "a_changed_column_type_stops_a_stream_load" }),
    };
    SabotageRefusalLoadCdcPositionUnorderable => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_load_cdc_position_unorderable",
        what: "RIVET_LOAD_CDC_POSITION_UNORDERABLE: a MongoDB CDC part an older rivet staged carries no clusterTime, so a ClickHouse change log cannot order it",
        codes: &[codes::LOAD_CDC_POSITION_UNORDERABLE],
        body: Body::External(External { file: "tests/live/live_clickhouse_load.rs", test: "a_mongo_stream_staged_by_an_older_rivet_is_refused_before_any_write_and_the_remedy_loads_it" }),
    };
    SabotageRefusalLoadRunNotLoadable => {
        matrix: Sabotage,
        id: "refusal_load_run_not_loadable",
        what: "RIVET_LOAD_RUN_NOT_LOADABLE: the runs to load are not complete under the prefix: no Success manifest, or parts gone",
        codes: &[codes::LOAD_RUN_NOT_LOADABLE],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_load_of_a_run_without_its_part_is_refused_and_walked_out" }),
    };
    SabotageRefusalLoadSourcesShared => {
        matrix: Sabotage,
        id: "refusal_load_sources_shared",
        what: "RIVET_LOAD_SOURCES_SHARED: a prefix or target table shared by two exports or two sources",
        codes: &[codes::LOAD_SOURCES_SHARED],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_load_of_a_prefix_two_exports_share_is_refused_and_walked_out" }),
    };
    SabotageRefusalLoadStagingObjectUnsafe => {
        matrix: Sabotage,
        id: "refusal_load_staging_object_unsafe",
        what: "RIVET_LOAD_STAGING_OBJECT_UNSAFE: an object under the staging prefix a rivet export did not write",
        codes: &[codes::LOAD_STAGING_OBJECT_UNSAFE],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_load_beside_an_oversized_manifest_is_refused_and_walked_out" }),
    };
    SabotageRefusalLoadTableBusy => {
        matrix: Sabotage,
        id: "refusal_load_table_busy",
        what: "RIVET_LOAD_TABLE_BUSY: another `rivet load` or `rivet compact` holds the table's lease",
        codes: &[codes::LOAD_TABLE_BUSY],
        body: Body::External(External { file: "tests/live/live_load_lease_keeper.rs", test: "a_load_beside_a_live_one_is_busy_and_walked_out" }),
    };
    SabotageRefusalLoadKeyColumnLandsInexact => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_load_key_column_lands_inexact",
        what: "RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT: an incremental load whose cursor lands as text or whose primary-key column lands finer-collapsed; declare the column's type under `columns:` and run the export again",
        codes: &[codes::LOAD_KEY_COLUMN_LANDS_INEXACT],
        body: Body::External(External { file: "tests/live/live_load_key_admission.rs", test: "an_oracle_number_cursor_is_refused_into_clickhouse" }),
    };
    SabotageRefusalLoadTargetObjectConflict => {
        matrix: Sabotage,
        id: "refusal_load_target_object_conflict",
        what: "RIVET_LOAD_TARGET_OBJECT_CONFLICT: the warehouse object at the target name is not what the load writes (a view, another object, a table beside its change log)",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_full_load_over_a_change_log_is_refused_and_walked_out" }),
    };
    SabotageCorruptKeysetRangeRows => {
        matrix: Sabotage,
        id: "corrupt_keyset_range_rows",
        what: "the `keyset_range` rows of an unfinished parallel keyset run edited: the resume delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_resume_over_edited_keyset_ranges_delivers_or_refuses", stem: "a_resume_over_edited_keyset_ranges_delivers_or_refuses" }),
    };
    SabotageTakeawaySourceSessionFull => {
        matrix: Sabotage,
        id: "takeaway_source_session_full",
        what: "every session of the login a live run (`mode: full`) reads as killed on the server (a login the cell creates: pg_terminate_backend, KILL; Oracle: the stand user's sessions whose statement names the table, ALTER SYSTEM KILL SESSION; MongoDB: killCursors and killOp on the collection of a resumable export): the run delivers or fails loudly, and the next run delivers the source and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly", stem: "a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly" }),
    };
    SabotageTakeawaySourceSessionIncremental => {
        matrix: Sabotage,
        id: "takeaway_source_session_incremental",
        what: "every session of the login a live run (`mode: incremental`) reads as killed on the server (a login the cell creates: pg_terminate_backend, KILL; Oracle: the stand user's sessions whose statement names the table, ALTER SYSTEM KILL SESSION; MongoDB: killCursors and killOp on the collection of a resumable export): the run delivers or fails loudly, and the next run delivers the source and `validate` passes",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly", stem: "a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly" }),
    };
    SabotageTakeawaySourceSessionRange => {
        matrix: Sabotage,
        id: "takeaway_source_session_range",
        what: "the session of the login a live run (range-chunked, no checkpoint) reads as is killed on the server once a part is delivered (a login the cell creates: pg_terminate_backend, KILL; Oracle: ALTER SYSTEM KILL SESSION): the chunk or page being read is read again over a new connection, and the same run delivers the source, each row once, and `validate` passes",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_run_whose_source_session_is_killed_delivers", stem: "a_range_run_whose_source_session_is_killed_delivers" }),
    };
    SabotageTakeawaySourceSessionRangeCheckpoint => {
        matrix: Sabotage,
        id: "takeaway_source_session_range_checkpoint",
        what: "every session of the login a live run (range-chunked, `chunk_checkpoint: true`) reads as killed on the server (a login the cell creates: pg_terminate_backend, KILL; Oracle: the stand user's sessions whose statement names the table, ALTER SYSTEM KILL SESSION; MongoDB: killCursors and killOp on the collection of a resumable export): the run delivers or fails loudly, and the next run delivers the source and `validate` passes",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly", stem: "a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly" }),
    };
    SabotageTakeawaySourceSessionKeyset => {
        matrix: Sabotage,
        id: "takeaway_source_session_keyset",
        what: "the session of the login a live run (keyset (`chunk_by_key`), no checkpoint) reads as is killed on the server once a part is delivered (a login the cell creates: pg_terminate_backend, KILL; Oracle: ALTER SYSTEM KILL SESSION): the chunk or page being read is read again over a new connection, and the same run delivers the source, each row once, and `validate` passes",
        codes: &[],
        needs: STRATEGIES,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_keyset_run_whose_source_session_is_killed_delivers", stem: "a_keyset_run_whose_source_session_is_killed_delivers" }),
    };
    SabotageTakeawaySourceSessionKeysetCheckpoint => {
        matrix: Sabotage,
        id: "takeaway_source_session_keyset_checkpoint",
        what: "every session of the login a live run (keyset (`chunk_by_key`), `chunk_checkpoint: true`) reads as killed on the server (a login the cell creates: pg_terminate_backend, KILL; Oracle: the stand user's sessions whose statement names the table, ALTER SYSTEM KILL SESSION; MongoDB: killCursors and killOp on the collection of a resumable export): the run delivers or fails loudly, and the next run delivers the source and `validate` passes",
        codes: &[],
        needs: STRATEGIES,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly", stem: "a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly" }),
    };
    SabotageTakeawaySourceSessionRangeParallel => {
        matrix: Sabotage,
        id: "takeaway_source_session_range_parallel",
        what: "every session of the login a live run (range-chunked, `parallel: 2`, no checkpoint) reads as killed on the server in the middle of a read: what was being read is read again over a new connection, and the same run delivers the source, each row once, and `validate` passes",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_parallel_run_whose_source_sessions_are_killed_delivers", stem: "a_range_parallel_run_whose_source_sessions_are_killed_delivers" }),
    };
    SabotageTakeawaySourceSessionKeysetParallel => {
        matrix: Sabotage,
        id: "takeaway_source_session_keyset_parallel",
        what: "every connection of a live run (key ranges, `parallel: 2`; MongoDB at `parallel: 2` and 1) cut once a part is delivered, and no new one let through until the run tries again: the page being read is read again over a new connection, and the same run delivers the source, each row once, and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_keyset_parallel_run_whose_connections_are_cut_delivers", stem: "a_keyset_parallel_run_whose_connections_are_cut_delivers" }),
    };
    SabotageTakeawaySourceSessionCdc => {
        matrix: Sabotage,
        id: "takeaway_source_session_cdc",
        what: "the session of a live CDC stream killed on the server (walsender, binlog dump thread, capture reader, LogMiner session, change stream)",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_cdc_held.rs", body: "a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly", stem: "a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly" }),
    };
    SabotageTakeawayDestinationReadOnlyRange => {
        matrix: Sabotage,
        id: "takeaway_destination_read_only_range",
        what: "the local destination of a live run (range-chunked, no checkpoint) made read-only after its first part: the run delivers or fails loudly, so does every run while it is away, and with it back a run delivers the source and `validate` passes",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly", stem: "a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly" }),
    };
    SabotageTakeawayDestinationReadOnlyRangeCheckpoint => {
        matrix: Sabotage,
        id: "takeaway_destination_read_only_range_checkpoint",
        what: "the local destination of a live run (range-chunked, `chunk_checkpoint: true`) made read-only after its first part: the run delivers or fails loudly, so does every run while it is away, and with it back a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly", stem: "a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly" }),
    };
    SabotageTakeawayBucketRemovedS3 => {
        matrix: Sabotage,
        id: "takeaway_bucket_removed_s3",
        what: "the s3 bucket of a live range-checkpoint run removed with everything in it once it holds an object, then created again empty: the run delivers or fails loudly, so does every run while it is away, and with it back a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_run_whose_s3_bucket_is_removed_delivers_or_fails_loudly_postgres" }),
    };
    SabotageTakeawayBucketRemovedGcs => {
        matrix: Sabotage,
        id: "takeaway_bucket_removed_gcs",
        what: "the gcs bucket of a live range-checkpoint run removed with everything in it once it holds an object, then created again empty: the run delivers or fails loudly, so does every run while it is away, and with it back a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_run_whose_gcs_bucket_is_removed_delivers_or_fails_loudly_postgres" }),
    };
    SabotageTakeawayBucketRemovedAzure => {
        matrix: Sabotage,
        id: "takeaway_bucket_removed_azure",
        what: "the azure bucket of a live range-checkpoint run removed with everything in it once it holds an object, then created again empty: the run delivers or fails loudly, so does every run while it is away, and with it back a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_run_whose_azure_bucket_is_removed_delivers_or_fails_loudly_postgres" }),
    };
    SabotageTakeawayStoreFallsSilentS3 => {
        matrix: Sabotage,
        id: "takeaway_store_falls_silent_s3",
        what: "the s3 store of a live range-checkpoint run keeps back its answers for 40 seconds and the run waits; then it answers nothing, a new request neither, and the wait ends within three minutes and is tried again, where 0.35.0 waited without end; with the store back the run delivers the source and `validate` passes",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_run_whose_s3_store_falls_silent_waits_or_ends" }),
    };
    SabotageTakeawayStoreFallsSilentGcs => {
        matrix: Sabotage,
        id: "takeaway_store_falls_silent_gcs",
        what: "the gcs store of a live range-checkpoint run keeps back its answers for 40 seconds and the run waits; then it answers nothing, a new request neither, and the wait ends within three minutes and is tried again, where 0.35.0 waited without end; with the store back the run delivers the source and `validate` passes",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_run_whose_gcs_store_falls_silent_waits_or_ends" }),
    };
    SabotageTakeawayStoreFallsSilentAzure => {
        matrix: Sabotage,
        id: "takeaway_store_falls_silent_azure",
        what: "the azure store of a live range-checkpoint run keeps back its answers for 40 seconds and the run waits; then it answers nothing, a new request neither, and the wait ends within three minutes and is tried again, where 0.35.0 waited without end; with the store back the run delivers the source and `validate` passes",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_run_whose_azure_store_falls_silent_waits_or_ends" }),
    };
    SabotageTakeawayStateReadOnlyIncremental => {
        matrix: Sabotage,
        id: "takeaway_state_read_only_incremental",
        what: "the SQLite state files of a live run (`mode: incremental`) made read-only once it has opened them: the run delivers or fails loudly, so does every run while it is away, and with it back a run delivers the source and `validate` passes",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly", stem: "a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly" }),
    };
    SabotageTakeawayStateReadOnlyRange => {
        matrix: Sabotage,
        id: "takeaway_state_read_only_range",
        what: "the SQLite state files of a live run (range-chunked, no checkpoint) made read-only once it has opened them: the run delivers or fails loudly, so does every run while it is away, and with it back a run delivers the source and `validate` passes",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly", stem: "a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly" }),
    };
    SabotageTakeawayStateReadOnlyRangeCheckpoint => {
        matrix: Sabotage,
        id: "takeaway_state_read_only_range_checkpoint",
        what: "the SQLite state files of a live run (range-chunked, `chunk_checkpoint: true`) made read-only once it has opened them: the run delivers or fails loudly, so does every run while it is away, and with it back a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly", stem: "a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly" }),
    };
    SabotageTakeawayPostgresStateCutOff => {
        matrix: Sabotage,
        id: "takeaway_postgres_state_cut_off",
        what: "the Postgres state database of a live range-checkpoint run (a scratch database on the state server) closed to connections and its sessions ended, then opened again: the run delivers or fails loudly, so does every run while it is away, and with it back a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_run_whose_postgres_state_is_cut_off_delivers_or_fails_loudly_postgres" }),
    };
    SabotageStateSessionsEnded => {
        matrix: Sabotage,
        id: "takeaway_postgres_state_sessions_ended",
        what: "the sessions of a live first run (full, and `mode: incremental` on the SQL engines) on a PostgreSQL state ended by the server, which takes new ones at once: the run delivers the source, records its end as `success`, and the next run goes on",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_state_session.rs", body: "a_run_whose_state_sessions_are_ended_records_its_end", stem: "a_run_whose_state_sessions_are_ended_records_its_end" }),
    };
    SabotageStateFileHeldByAnotherProgram => {
        matrix: Sabotage,
        id: "takeaway_state_file_held_by_another_program",
        what: "another program holds the write lock of the SQLite state for longer than rivet waits: `rivet run` and `rivet state reset` stop with exit 2 and name the cause, and once the file is free the same commands pass and the source is delivered",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_state_locked.rs", body: "a_held_state_file_stops_the_run_as_retryable", stem: "a_held_state_file_stops_the_run_as_retryable" }),
    };
    SabotageStateDiskFull => {
        matrix: Sabotage,
        id: "takeaway_postgres_state_disk_full",
        what: "the disk of the PostgreSQL state fills once a live run has a part (full, `mode: incremental` and range-chunked on the SQL engines): each stops with exit 2, and with room again the next run delivers the source",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_state_full.rs", body: "a_full_state_disk_stops_the_run_as_retryable", stem: "a_full_state_disk_stops_the_run_as_retryable" }),
    };
    SabotageStateEndNotStored => {
        matrix: Sabotage,
        id: "takeaway_state_refuses_the_end_of_a_run",
        what: "the state refuses the row a run ends with: the run delivers the source and does not exit 0, and the next run does",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_state_full.rs", body: "a_run_whose_end_is_not_stored_does_not_exit_zero", stem: "a_run_whose_end_is_not_stored_does_not_exit_zero" }),
    };
    SabotageStateServerSilent => {
        matrix: Sabotage,
        id: "takeaway_postgres_state_silent",
        what: "the PostgreSQL state server of a live incremental run keeps its connections and answers nothing more: the run stops with exit 2, publishes no manifest, and once the server answers a run delivers the source",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_state_session.rs", test: "a_run_whose_state_server_falls_silent_stops_and_runs_again" }),
    };
    SabotageKilledExportUpload => {
        matrix: Sabotage,
        id: "killed_export_upload",
        what: "a batch run of each mode killed with SIGKILL while it sends a part in pieces, in S3 and, for `mode: full`, in GCS: a run started beside it takes nothing from it, the next run aborts every upload the killed one left and none of another name, and each row is delivered once",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_unfinished_upload.rs", body: "a_killed_export_leaves_no_upload", stem: "a_killed_export_leaves_no_upload" }),
    };
    SabotageKilledStreamUpload => {
        matrix: Sabotage,
        id: "killed_stream_upload",
        what: "a `mode: cdc` run killed with SIGKILL while it sends a part in pieces to S3: the next run aborts the upload and none of another name, and each change is delivered once",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_unfinished_upload.rs", body: "a_killed_stream_leaves_no_upload", stem: "a_killed_stream_leaves_no_upload" }),
    };
    SabotageLiveRunUpload => {
        matrix: Sabotage,
        id: "live_run_upload",
        what: "an export started a second time while its first run sends a part in pieces: the second run is refused and aborts nothing, the first one delivers every row",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_unfinished_upload.rs", test: "a_live_run_keeps_its_upload_and_delivers" }),
    };
    SabotageLoadLosesItsState => {
        matrix: Sabotage,
        id: "takeaway_postgres_state_of_a_load",
        what: "the connection to the PostgreSQL state is cut at each step of a full load, between the two times the load opens it included: no such load exits 0, and the table another state's loads made keeps its rows",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_load_lost_ledger_row.rs", test: "a_load_that_loses_its_state_writes_nothing" }),
    };
    SabotageStateTextWithANul => {
        matrix: Sabotage,
        id: "hostile_key_with_a_nul_in_the_state",
        what: "a text cursor, a keyset resume key and a range bound that hold U+0000 (on PostgreSQL, which stores none, a text that looks like the state's own escape), kept in the SQLite and in the PostgreSQL state: the next run goes on after the key, and one more run adds nothing, nor does a run on a `state copy` of the SQLite state",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_state_nul_text.rs", body: "a_key_with_a_nul_is_kept_in_the_state", stem: "a_key_with_a_nul_is_kept_in_the_state" }),
    };
    SabotageTakeawaySelectRevoked => {
        matrix: Sabotage,
        id: "takeaway_select_revoked",
        what: "the SELECT of the login a live range-checkpoint run reads as (a login the cell creates) revoked after its first part: the run delivers or fails loudly, every run without the privilege fails loudly, and with it granted back a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_run_whose_select_is_revoked_fails_loudly_and_recovers", stem: "a_run_whose_select_is_revoked_fails_loudly_and_recovers" }),
    };
    SabotageRefusalStateChunkCheckpointGone => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_chunk_checkpoint_gone",
        what: "RIVET_STATE_CHUNK_CHECKPOINT_GONE: the checkpoint rows of a chunk run removed while it ran (a trigger in the SQLite state removes them when its second task completes); refused twice while the trigger is there, with it dropped `run the export again` delivers, and `state reset-chunks` with it still there leaves the refusal",
        codes: &[codes::STATE_CHUNK_CHECKPOINT_GONE],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out", stem: "a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateLeaseLost => {
        matrix: Sabotage,
        id: "refusal_state_lease_lost",
        what: "RIVET_STATE_LEASE_LOST: a PostgreSQL-state `rivet load` or `rivet compact` whose table lease stopped being its own (not renewed within the TTL, or taken by another holder) before the warehouse write",
        codes: &[codes::STATE_LEASE_LOST],
        body: Body::Open("refused by its code with the ledger row `refused` and no warehouse table, refused again as busy while the other holder is there, then loaded once that holder ends (the remedy the action names) in live_load_lease_keeper::a_load_whose_lease_is_taken_mid_load_writes_nothing_and_is_recorded_refused; not walked through the rig's refusal walk (one wrong remedy), and `rivet compact` has no cell"),
    };
    SabotageRefusalStateRunLeaseLost => {
        matrix: Sabotage,
        id: "refusal_state_run_lease_lost",
        what: "RIVET_STATE_RUN_LEASE_LOST: a batch run stalled past its export lease TTL while another run took the export over stops as busy (exit 2) naming the code, publishes no manifest and no `_SUCCESS`, removes the parts it wrote, and the manifest the run that took over left names only parts that exist",
        codes: &[codes::STATE_RUN_LEASE_LOST],
        body: Body::Open("refused by its code with exit 2 and no manifest of its own, the manifest of the run that took the export over naming only parts that exist and the destination holding every source id once, in property_no_debris_after_stop_published::a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_postgres, and for a stall inside the --reconcile count, after the first lease check, in property_no_debris_after_stop_published::a_lease_lost_while_the_run_counts_its_source_publishes_nothing_postgres; not walked through the rig's refusal walk (a rerun of a snapshot delivers the rows again by design, so the walk's remedy step is not graded)"),
    };
    SabotageRefusalStateRunInProgress => {
        matrix: Sabotage,
        id: "refusal_state_run_in_progress",
        what: "RIVET_STATE_RUN_IN_PROGRESS: `state reset` beside a live checkpointed run of the export; refused twice, `state reset-chunks` beside it is refused too and `--stuck-checkpoints` leaves its checkpoint, then `wait for it to finish` and (a second live run) `stop that process` each let the reset through, and a run then delivers the source",
        codes: &[codes::STATE_RUN_IN_PROGRESS],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_state_reset_beside_a_live_run_is_refused_and_walked_out", stem: "a_state_reset_beside_a_live_run_is_refused_and_walked_out" }),
    };
    SabotageResetChunksOtherSourceBesideLiveRun => {
        matrix: Sabotage,
        id: "reset_chunks_other_source_beside_live_run",
        what: "`state reset-chunks` and `--stuck-checkpoints` from a config of the same export name on another source, beside a live checkpointed run: both answer without removing a chunk run or task, and the run delivers every row (RIVET_STATE_CHUNK_CHECKPOINT_GONE is not reached)",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_state_reset_live_run.rs", body: "a_reset_from_another_source_leaves_the_live_runs_checkpoint", stem: "a_reset_from_another_source_leaves_the_live_runs_checkpoint" }),
    };
    SabotageResetChunksUnresolvedSourceBesideLiveRun => {
        matrix: Sabotage,
        id: "reset_chunks_unresolved_source_beside_live_run",
        what: "`state reset-chunks` and `--stuck-checkpoints` from the run's own config with its `url_env` unset, beside a live checkpointed run: both stop by code (RIVET_CONFIG_SECRET_UNSET) naming the unresolved source, nothing is removed, and the run delivers every row",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_state_reset_live_run.rs", body: "a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint", stem: "a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint" }),
    };
    SabotageRefusalStateUpgradeBesideLiveRun => {
        matrix: Sabotage,
        id: "refusal_state_upgrade_beside_live_run",
        what: "RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN: this build runs an export beside a run of the previous release paused under its run lease on the SQLite state of its older schema; refused with the schema unchanged and the previous release then runs again and delivers; beside a lease file the cell holds it is refused twice, `rivet state reset` is refused the same way, and `Stop or wait for that run of the older release, then run again` (the cell lets go) migrates the state and delivers the source",
        codes: &[codes::STATE_UPGRADE_BESIDE_LIVE_RUN],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "the_previous_release_runs_again_after_this_build_was_refused_beside_it_on_sqlite_state_postgres" }),
    };
    SabotageRefusalStateLockTimeout => {
        matrix: Sabotage,
        id: "refusal_state_lock_timeout",
        what: "RIVET_STATE_LOCK_TIMEOUT: `state reset --lock-wait 2` beside a live checkpointed run of the export; it waits, names the holder, and stops by code twice, the same wait again stops again, and `give --lock-wait more seconds` takes the lease once the run ends, then a run delivers the source",
        codes: &[codes::STATE_LOCK_TIMEOUT],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out", stem: "a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out" }),
    };
    SabotageBesideRunIncremental => {
        matrix: Sabotage,
        id: "beside_run_incremental",
        what: "a second `rivet run` beside a live one of the same export (`mode: incremental`): each delivers or refuses by code, and a run then delivers the source and `validate` passes",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_second_incremental_run_beside_a_live_one_delivers_or_refuses", stem: "a_second_incremental_run_beside_a_live_one_delivers_or_refuses" }),
    };
    SabotageBesideRunRange => {
        matrix: Sabotage,
        id: "beside_run_range",
        what: "a second `rivet run` beside a live one of the same export (range-chunked, no checkpoint): each delivers or refuses by code, and a run then delivers the source and `validate` passes",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_second_range_run_beside_a_live_one_delivers_or_refuses", stem: "a_second_range_run_beside_a_live_one_delivers_or_refuses" }),
    };
    SabotageBesideRunKeyset => {
        matrix: Sabotage,
        id: "beside_run_keyset",
        what: "a second `rivet run` beside a live one of the same export (keyset (`chunk_by_key`), no checkpoint): each delivers or refuses by code, and a run then delivers the source and `validate` passes",
        codes: &[],
        needs: STRATEGIES,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_second_keyset_run_beside_a_live_one_delivers_or_refuses", stem: "a_second_keyset_run_beside_a_live_one_delivers_or_refuses" }),
    };
    SabotageBesideRunKeysetCheckpoint => {
        matrix: Sabotage,
        id: "beside_run_keyset_checkpoint",
        what: "a second `rivet run` beside a live one of the same export (keyset (`chunk_by_key`), `chunk_checkpoint: true`): each delivers or refuses by code, and a run then delivers the source and `validate` passes",
        codes: &[],
        needs: STRATEGIES,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses", stem: "a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses" }),
    };
    SabotageBesideRunSameInstant => {
        matrix: Sabotage,
        id: "beside_run_same_instant",
        what: "runs of one unthrottled single-runner export (`mode: incremental`; `full` names its part through the same function) started together, in rounds on a fresh state and destination: each delivers or refuses by code, no part is declared by two runs, every part is named `<export>_<yyyymmdd>_<hhmmss>_<mmm>_<pid>_<nonce>` after the run that declares it, and a run then delivers the source and `validate` passes. MongoDB has the row beside_run_same_instant_parallel_reader, one run of the parallel reader and the name only: its export is `mode: full`, and two `full` runs started together are the concurrent_full_runs row. Before the part was named after its run, two runs that ended their read in one millisecond wrote one file name (`rig oracle: COUNTER: this run's Success manifests declare 1600 rows, their parts hold 600`)",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "incremental_runs_started_together_each_declare_their_own_part", stem: "incremental_runs_started_together_each_declare_their_own_part" }),
    };
    SabotageBesideRunSameInstantParallelReader => {
        matrix: Sabotage,
        id: "beside_run_same_instant_parallel_reader",
        what: "every part a run declares is named after that run. The MongoDB cell is one run of the parallel reader: a MongoDB export is `mode: full`, and two `full` runs started together are the concurrent_full_runs row; each other column is the cell of beside_run_same_instant, whose runs are started together",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "parallel_parts_are_named_after_their_run_mongo" }),
    };
    SabotageBesideRunCdc => {
        matrix: Sabotage,
        id: "beside_run_cdc",
        what: "a second `rivet run` beside a live one of the same CDC stream",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_cdc_held.rs", body: "a_second_cdc_run_beside_a_live_one_delivers_or_refuses", stem: "a_second_cdc_run_beside_a_live_one_delivers_or_refuses" }),
    };
    SabotageBesideStateReset => {
        matrix: Sabotage,
        id: "beside_state_reset",
        what: "`rivet state reset` and `rivet state reset-chunks` beside a live incremental run that continues a stored cursor (no run lease): each delivers or refuses by code, and a run then delivers the source and `validate` passes",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_state_reset_beside_a_live_incremental_run_delivers_or_refuses", stem: "a_state_reset_beside_a_live_incremental_run_delivers_or_refuses" }),
    };
    SabotageBesideLeaseFileRemoved => {
        matrix: Sabotage,
        id: "beside_lease_file_removed",
        what: "the lease file of a live checkpointed run deleted beside it (SQLite state), then `rivet state reset`: the reset and the live run each deliver or refuse by code, and a run then delivers the source and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_deleted_lease_file_beside_a_live_run_delivers_or_refuses", stem: "a_deleted_lease_file_beside_a_live_run_delivers_or_refuses" }),
    };
    SabotageBesideValidate => {
        matrix: Sabotage,
        id: "beside_validate",
        what: "`rivet validate` beside a live range-checkpoint run: it passes or fails verification loudly, the run delivers or refuses by code, and a run then delivers the source and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "validate_beside_a_live_run_delivers_or_fails_loudly", stem: "validate_beside_a_live_run_delivers_or_fails_loudly" }),
    };
    SabotageBesideReconcile => {
        matrix: Sabotage,
        id: "beside_reconcile",
        what: "`rivet reconcile` beside a live range-checkpoint run: it reports or fails loudly, the run delivers or refuses by code, and a run then delivers the source and `validate` passes",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "reconcile_beside_a_live_run_delivers_or_fails_loudly", stem: "reconcile_beside_a_live_run_delivers_or_fails_loudly" }),
    };
    SabotageBesideRepair => {
        matrix: Sabotage,
        id: "beside_repair",
        what: "`rivet repair --execute` beside a live range-checkpoint run: it repairs or fails loudly, the run delivers or refuses by code, and a run then delivers the source and `validate` passes",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "repair_beside_a_live_run_delivers_or_fails_loudly", stem: "repair_beside_a_live_run_delivers_or_fails_loudly" }),
    };
    SabotageBesideLoad => {
        matrix: Sabotage,
        id: "beside_load",
        what: "`rivet load` beside a live run of the export it loads",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_load_beside_a_live_run_delivers_the_round_before_it" }),
    };
    SabotageCorruptChunkTaskMarkedCompletedResume => {
        matrix: Sabotage,
        id: "corrupt_chunk_task_marked_completed_resume",
        what: "an unfinished range-chunk run whose pending task is marked `completed` in chunk_task, continued with `rivet run --resume`: it delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "run_resume_over_a_task_marked_completed_delivers_or_refuses", stem: "run_resume_over_a_task_marked_completed_delivers_or_refuses" }),
    };
    SabotageCorruptChunkTaskBoundsResume => {
        matrix: Sabotage,
        id: "corrupt_chunk_task_bounds_resume",
        what: "an unfinished range-chunk run whose pending task has a lowered upper bound (a hole between two tasks), continued with `rivet run --resume`: it delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "run_resume_over_edited_task_bounds_delivers_or_refuses", stem: "run_resume_over_edited_task_bounds_delivers_or_refuses" }),
    };
    SabotageCorruptChunkTasksDeletedResume => {
        matrix: Sabotage,
        id: "corrupt_chunk_tasks_deleted_resume",
        what: "an unfinished range-chunk run whose chunk_task rows are deleted, chunk_run kept, continued with `rivet run --resume`: it delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "run_resume_over_deleted_tasks_delivers_or_refuses", stem: "run_resume_over_deleted_tasks_delivers_or_refuses" }),
    };
    SabotageCorruptCommittedPartTruncatedResume => {
        matrix: Sabotage,
        id: "corrupt_committed_part_truncated_resume",
        what: "an unfinished range-chunk run one of whose committed parts is cut in half, continued with `rivet run --resume`: it delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "run_resume_over_a_truncated_committed_part_delivers_or_refuses", stem: "run_resume_over_a_truncated_committed_part_delivers_or_refuses" }),
    };
    SabotageCorruptCommittedPartReplacedResume => {
        matrix: Sabotage,
        id: "corrupt_committed_part_replaced_resume",
        what: "an unfinished range-chunk run one of whose committed parts is replaced by its sibling's bytes, continued with `rivet run --resume`: it delivers the source or refuses",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "run_resume_over_a_replaced_committed_part_delivers_or_refuses", stem: "run_resume_over_a_replaced_committed_part_delivers_or_refuses" }),
    };
    SabotageCorruptStagedPartSnowflakeFullLoad => {
        matrix: Sabotage,
        id: "corrupt_staged_part_snowflake_full_load",
        what: "a Snowflake full load over a run whose staged part is unreadable: the COPY fails, the table keeps the rows the last load landed (read through DuckDB's snowflake extension) and no staging table is left; the next export and load land the source. The load never reads the source engine, so a PostgreSQL and a MySQL source carry its one code path",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_snowflake_load.rs", test: "snowflake_full_load_that_fails_keeps_the_last_table" }),
    };
    SabotageCorruptStagedPartSnowflakeFullLoadMysql => {
        matrix: Sabotage,
        id: "corrupt_staged_part_snowflake_full_load_mysql",
        what: "the condition of row `corrupt_staged_part_snowflake_full_load` over a MySQL source",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_snowflake_load.rs", test: "snowflake_full_load_of_a_mysql_table_that_fails_keeps_the_last_table" }),
    };
    SabotageKillFull => {
        matrix: Sabotage,
        id: "kill_full",
        what: "the process killed at each named point of a run (`mode: full`; points: after_source_read, after_file_write, after_manifest_update): between the crash and the recovery `state show`, `state chunks` and `state runs` answer and `validate` passes or fails loudly, then a plain run delivers the source, `validate` passes and the prefix holds each row once",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_full_run_killed_at_each_point_recovers", stem: "a_full_run_killed_at_each_point_recovers" }),
    };
    SabotageKillIncremental => {
        matrix: Sabotage,
        id: "kill_incremental",
        what: "the process killed at each named point of a run (`mode: incremental`; points: after_source_read, after_file_write, after_manifest_update, after_cursor_commit): between the crash and the recovery `state show`, `state chunks` and `state runs` answer and `validate` passes or fails loudly, then a plain run delivers the source, `validate` passes and the prefix holds each row once",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_incremental_run_killed_at_each_point_recovers", stem: "a_incremental_run_killed_at_each_point_recovers" }),
    };
    SabotageKillRange => {
        matrix: Sabotage,
        id: "kill_range",
        what: "the process killed at each named point of a run (range-chunked, no checkpoint; points: after_file_write, after_manifest_update): between the crash and the recovery `state show`, `state chunks` and `state runs` answer and `validate` passes or fails loudly, then a plain run delivers the source, `validate` passes and the prefix holds each row once",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_run_killed_at_each_point_recovers", stem: "a_range_run_killed_at_each_point_recovers" }),
    };
    SabotageKillRangeCheckpoint => {
        matrix: Sabotage,
        id: "kill_range_checkpoint",
        what: "the process killed at each named point of a run (range-chunked, `chunk_checkpoint: true`; points: after_chunk_file:2, after_chunk_complete:2, after_chunk_complete:9, after_manifest_update): between the crash and the recovery `state show`, `state chunks` and `state runs` answer and `validate` passes or fails loudly, then a plain run delivers the source, `validate` passes and the prefix holds each row once",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_checkpoint_run_killed_at_each_point_recovers", stem: "a_range_checkpoint_run_killed_at_each_point_recovers" }),
    };
    SabotageKillRangeCheckpointParallel => {
        matrix: Sabotage,
        id: "kill_range_checkpoint_parallel",
        what: "the process killed at each named point of a run (range-chunked, `chunk_checkpoint: true`, `parallel: 2`; points: after_chunk_file:2, after_chunk_complete:2): between the crash and the recovery `state show`, `state chunks` and `state runs` answer and `validate` passes or fails loudly, then a plain run delivers the source, `validate` passes and the prefix holds each row once",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_checkpoint_parallel_run_killed_at_each_point_recovers", stem: "a_range_checkpoint_parallel_run_killed_at_each_point_recovers" }),
    };
    SabotageKillKeyset => {
        matrix: Sabotage,
        id: "kill_keyset",
        what: "the process killed at each named point of a run (keyset, no checkpoint; points: keyset_after_open_before_first_page, after_keyset_page:2, keyset_after_data_complete, after_manifest_update): between the crash and the recovery `state show`, `state chunks` and `state runs` answer and `validate` passes or fails loudly, then a plain run delivers the source, `validate` passes and the prefix holds each row once",
        codes: &[],
        needs: STRATEGIES,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_keyset_run_killed_at_each_point_recovers", stem: "a_keyset_run_killed_at_each_point_recovers" }),
    };
    SabotageKillKeysetCheckpoint => {
        matrix: Sabotage,
        id: "kill_keyset_checkpoint",
        what: "the process killed at each named point of a run (keyset, `chunk_checkpoint: true`; points: keyset_after_open_before_first_page, after_keyset_page:2, keyset_after_data_complete, after_manifest_update): between the crash and the recovery `state show`, `state chunks` and `state runs` answer and `validate` passes or fails loudly, then a plain run delivers the source, `validate` passes and the prefix holds each row once",
        codes: &[],
        needs: STRATEGIES,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_keyset_checkpoint_run_killed_at_each_point_recovers", stem: "a_keyset_checkpoint_run_killed_at_each_point_recovers" }),
    };
    SabotageKillKeysetCheckpointParallel => {
        matrix: Sabotage,
        id: "kill_keyset_checkpoint_parallel",
        what: "the process killed at each named point of a run (keyset, `chunk_checkpoint: true`, `parallel: 2`; points: keyset_parallel_range_committed:0): between the crash and the recovery `state show`, `state chunks` and `state runs` answer and `validate` passes or fails loudly, then a plain run delivers the source, `validate` passes and the prefix holds each row once",
        codes: &[],
        needs: STRATEGIES,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers", stem: "a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers" }),
    };
    SabotageKillThenSourceGrowsRangeCheckpoint => {
        matrix: Sabotage,
        id: "kill_then_source_grows_range_checkpoint",
        what: "a checkpointed run (range-chunked) killed at `after_chunk_complete:2`, then three more source rows: the next run plans the keys past the stored plan and delivers the source as it is now, every id declared once, and the export validates",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source", stem: "a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source" }),
    };
    SabotageKillThenSourceGrowsRangeCheckpointResume => {
        matrix: Sabotage,
        id: "kill_then_source_grows_range_checkpoint_resume",
        what: "the same crash and growth, continued with `rivet run --resume`: it delivers the source as it is now, every id declared once",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source", stem: "a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source" }),
    };
    SabotageKillThenSourceGrowsRangeCheckpointParallel => {
        matrix: Sabotage,
        id: "kill_then_source_grows_range_checkpoint_parallel",
        what: "a checkpointed run (range-chunked, `parallel: 2`) killed at `after_chunk_complete:2`, then three more source rows: the next run plans the keys past the stored plan and delivers the source as it is now, every id declared once, and the export validates",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source", stem: "a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source" }),
    };
    SabotageKillThenSourceGrowsRangeCheckpointParallelResume => {
        matrix: Sabotage,
        id: "kill_then_source_grows_range_checkpoint_parallel_resume",
        what: "the same crash and growth under `parallel: 2`, continued with `rivet run --resume`: it delivers the source as it is now, every id declared once",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source", stem: "a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source" }),
    };
    SabotageKillThenSourceGrowsKeysetCheckpoint => {
        matrix: Sabotage,
        id: "kill_then_source_grows_keyset_checkpoint",
        what: "a checkpointed run (keyset) killed at `after_keyset_page:2`, then three more source rows: the next run delivers the source as it is now, every id declared once, and the export validates",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source", stem: "a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source" }),
    };
    SabotageKillThenSourceGrowsKeysetCheckpointParallel => {
        matrix: Sabotage,
        id: "kill_then_source_grows_keyset_checkpoint_parallel",
        what: "a checkpointed run (keyset, `parallel: 2`) killed when its last key range committed (`keyset_parallel_range_committed:1`), then three more source rows: the next run reads past the highest key that range recorded and delivers the source as it is now, every id declared once",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source", stem: "a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source" }),
    };
    SabotageKillThenSourceGrowsKeysetCheckpointParallelNoRecordedTop => {
        matrix: Sabotage,
        id: "kill_then_source_grows_keyset_checkpoint_parallel_no_recorded_top",
        what: "the same crash and growth over ranges that recorded no highest key (`keyset_range.max_key` NULL, as a state written before the key was recorded): the next run reads the committed last range again, declares none of its parts twice, and delivers the source as it is now",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source", stem: "a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source" }),
    };
    SabotageKillThenSourceFillsEmptyRangeCheckpoint => {
        matrix: Sabotage,
        id: "kill_then_source_fills_empty_range_checkpoint",
        what: "a range-checkpoint run of an empty table killed after its one task completed (`after_chunk_complete:0`), then 40 source rows: the next run, which holds no part, is planned again and delivers the source",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source", stem: "a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source" }),
    };
    SabotageKillThenSourceFillsEmptyRangeCheckpointResume => {
        matrix: Sabotage,
        id: "kill_then_source_fills_empty_range_checkpoint_resume",
        what: "the same crash over an empty table that then fills, continued with `rivet run --resume`: it delivers the source",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source", stem: "a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source" }),
    };
    SabotageKillChunkRunOpenFails => {
        matrix: Sabotage,
        id: "kill_chunk_run_open_fails",
        what: "the first `chunk_task` insert of a new chunk run fails (a trigger in the SQLite state; the run and its tasks are one transaction, crates/rivet-state/src/state/checkpoint.rs `open_chunk_run`): the run fails loudly twice and leaves no unfinished chunk run, and with the trigger dropped a run delivers the source",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers", stem: "a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers" }),
    };
    SabotageKillStateReset => {
        matrix: Sabotage,
        id: "kill_state_reset",
        what: "the process killed inside `rivet state reset`",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage_ops.rs", test: "a_state_reset_killed_inside_changes_nothing_or_is_finished_by_the_same_command" }),
    };
    SabotageKillRepair => {
        matrix: Sabotage,
        id: "kill_repair",
        what: "the process killed inside `rivet repair --execute`",
        codes: &[],
        body: Body::External(External { file: "tests/live/audit_repair.rs", test: "a_repair_killed_inside_is_finished_by_the_same_command" }),
    };
    SabotageKillLoad => {
        matrix: Sabotage,
        id: "kill_load",
        what: "the process killed at each named point of `rivet load` (ClickHouse full load; cited from tests/live/live_clickhouse_load.rs)",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_clickhouse_load.rs", test: "a_full_load_killed_at_each_fault_point_re_runs_to_the_source" }),
    };
    SabotageRefusalStateCursorDestinationMismatch => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_cursor_destination_mismatch",
        what: "RIVET_STATE_CURSOR_DESTINATION_MISMATCH: `destination.path` edited between two runs with no reset, an incremental export that ran once and has three new source rows (MongoDB: a `resume: true` export); the destination restored continues and `state reset` delivers the source where the config points now, `state reset-chunks` and `state accept` leave the refusal",
        codes: &[codes::STATE_CURSOR_DESTINATION_MISMATCH],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out", stem: "an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateCursorSourceRespelled => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_cursor_source_respelled",
        what: "RIVET_STATE_CURSOR_SOURCE_RESPELLED: an incremental export (MongoDB: a `resume: true` export) that ran once against `127.0.0.1`, then the same server spelled `localhost` and three new source rows; `state accept` moves the progress and the run continues, `state accept` then `state reset` over an emptied destination and a destination of its own deliver the source whole, `state reset` and `state reset-chunks` leave the refusal",
        codes: &[codes::STATE_CURSOR_SOURCE_RESPELLED],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out", stem: "an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateInterruptedRunRespelled => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_interrupted_run_respelled",
        what: "RIVET_STATE_CURSOR_SOURCE_RESPELLED: a checkpointed range-chunk run and a keyset run (MongoDB: a `resume: true` export) killed against `127.0.0.1`, then the same server under another address; `state accept` moves the run and the next one finishes it, `state accept` then `state reset` over an emptied destination and a destination of its own deliver the source whole, `state reset` and `state reset-chunks` leave the refusal",
        codes: &[codes::STATE_CURSOR_SOURCE_RESPELLED],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out", stem: "an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateExportRenamed => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_export_renamed",
        what: "RIVET_STATE_EXPORT_RENAMED: an incremental export (MongoDB: a `resume: true` export; SQL engines also `keyset_incremental`) that ran once, then only its `name:` edited and three new source rows; `state accept` moves the progress and the run continues, the old name put back continues, `state accept` then `state reset` over an emptied destination and a destination of its own deliver the source whole, `state reset` and `state reset-chunks` leave the refusal",
        codes: &[codes::STATE_EXPORT_RENAMED],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_renamed_export_is_refused_and_walked_out", stem: "a_renamed_export_is_refused_and_walked_out" }),
    };
    SabotageRefusalStateProgressLost => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_state_progress_lost",
        what: "RIVET_STATE_PROGRESS_LOST: an incremental export (MongoDB: a `resume: true` export; SQL engines also `keyset_incremental`) that ran twice, then its state database deleted and three new source rows; the state put back continues, `state accept` continues from the cursor of the manifest, an emptied destination and a destination of its own deliver the source whole, `state reset` and `state reset-chunks` leave the refusal",
        codes: &[codes::STATE_PROGRESS_LOST],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_export_whose_state_was_lost_is_refused_and_walked_out", stem: "an_export_whose_state_was_lost_is_refused_and_walked_out" }),
    };
    SabotageRefusalPlanArtifactStale => {
        matrix: Sabotage,
        id: "refusal_plan_artifact_stale",
        what: "RIVET_PLAN_ARTIFACT_STALE: a plan artifact older than 24 h, or whose cursor snapshot the state no longer matches, applied without `--force`",
        codes: &[codes::PLAN_ARTIFACT_STALE],
        body: Body::External(External { file: "tests/live/live_source_refusals.rs", test: "a_stale_plan_is_refused_and_walked_out" }),
    };
    SabotageRefusalPlanChunkKeyNull => {
        matrix: Sabotage,
        id: "refusal_plan_chunk_key_null",
        what: "RIVET_PLAN_CHUNK_KEY_NULL: a range or date `chunk_column` with NULL values (also a `--pool --split` key), which every window's predicate would drop",
        codes: &[codes::PLAN_CHUNK_KEY_NULL],
        body: Body::External(External { file: "tests/live/live_source_refusals.rs", test: "a_chunk_key_with_nulls_is_refused_and_walked_out" }),
    };
    SabotageRefusalPlanCursorNullable => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_plan_cursor_nullable",
        what: "RIVET_PLAN_CURSOR_NULLABLE: an incremental `cursor_column` that can hold NULL without `incremental_cursor_mode: coalesce`, whose NULL-cursor rows are exported once and never again",
        codes: &[codes::PLAN_CURSOR_NULLABLE],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_cursor_admission.rs", body: "nullable_cursor_is_refused", stem: "nullable_cursor_is_refused" }),
    };
    SabotageRefusalPlanCursorNullableMadeByTheQuery => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_plan_cursor_nullable__made_by_the_query",
        what: "RIVET_PLAN_CURSOR_NULLABLE: the cursor column is NOT NULL in its table and an outer join, an expression, a scalar subquery, a rollup or a union, sent as a query or read from a view, makes NULL of it: every row is delivered while the query returns no NULL, and once a row has one check, doctor, plan and run are refused, exit 5; MySQL, and a view its catalog calls nullable, are refused from the start",
        codes: &[codes::PLAN_CURSOR_NULLABLE],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_cursor_admission.rs", body: "a_null_the_query_makes_is_refused", stem: "a_null_the_query_makes_is_refused" }),
    };
    SabotageRefusalPlanCursorTypeUnsupported => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_plan_cursor_type_unsupported",
        what: "RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED: an incremental `cursor_column` whose landed type the cursor cannot render (boolean, time, binary, array, a timestamp unit other than microsecond or nanosecond)",
        codes: &[codes::PLAN_CURSOR_TYPE_UNSUPPORTED],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_cursor_admission.rs", body: "unrenderable_cursor_is_refused", stem: "unrenderable_cursor_is_refused" }),
    };
    SabotageRefusalSourceKeysetKeyCoarse => {
        matrix: Sabotage,
        id: "refusal_source_keyset_key_coarse",
        what: "RIVET_SOURCE_KEYSET_KEY_COARSE: a keyset page that ends on the key value it started after (a TIMESTAMP(7..9) key read at microseconds)",
        codes: &[codes::SOURCE_KEYSET_KEY_COARSE],
        body: Body::Open("asserted by its code offline (keyset: a_coarse_key_an_unreadable_key_and_gone_pages_are_refused_by_code) and reached by no stand case known: a key finer than a microsecond is refused before the first page as RIVET_PLAN_CHUNK_KEY_UNUSABLE (run on Oracle TIMESTAMP(9), live_keyset_key_type), so this refusal is a second line behind that one"),
    };
    SabotageRefusalStateChunkRunUnfinished => {
        matrix: Sabotage,
        id: "refusal_state_chunk_run_unfinished",
        what: "RIVET_STATE_CHUNK_RUN_UNFINISHED: a `rivet repair` that meets an unfinished chunk checkpoint run of its export (a plain run resumes one)",
        codes: &[codes::STATE_CHUNK_RUN_UNFINISHED],
        body: Body::External(External { file: "tests/live/live_source_refusals.rs", test: "an_unfinished_chunk_run_is_refused_and_walked_out" }),
    };
    SabotageRefusalDestCommittedPartGone => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_dest_committed_part_gone",
        what: "RIVET_DEST_COMMITTED_PART_GONE: a part a checkpoint committed, or a part the current manifest of a finished export names, is gone from the destination when the run resumes",
        codes: &[codes::DEST_COMMITTED_PART_GONE],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_operator_contract.rs", body: "resume_over_a_finished_export_with_a_gone_part_is_refused", stem: "resume_over_a_finished_export_with_a_gone_part_is_refused" }),
    };
    SabotageRefusalDestControlArtifactInvalid => {
        matrix: Sabotage,
        id: "refusal_dest_control_artifact_invalid",
        what: "RIVET_DEST_CONTROL_ARTIFACT_INVALID: a manifest at the prefix that does not parse, or is larger than the control-artifact read cap",
        codes: &[codes::DEST_CONTROL_ARTIFACT_INVALID],
        body: Body::External(External { file: "tests/live/live_source_refusals.rs", test: "a_damaged_manifest_is_refused_and_walked_out" }),
    };
    SabotageRefusalSourceKeysetKeyUnordered => {
        matrix: Sabotage,
        id: "refusal_source_keyset_key_unordered",
        what: "RIVET_SOURCE_KEYSET_KEY_UNORDERED: a MongoDB `_id` span a `$gt` seek cannot page over (a NaN at either end, or more than one BSON type bracket) under `page_size` or `parallel`",
        codes: &[codes::SOURCE_KEYSET_KEY_UNORDERED],
        body: Body::External(External { file: "tests/live/live_source_refusals.rs", test: "a_key_of_two_types_is_refused_and_walked_out" }),
    };
    SabotageRefusalSourceIdTypesMixed => {
        matrix: Sabotage,
        id: "refusal_source_id_types_mixed",
        what: "RIVET_SOURCE_ID_TYPES_MIXED: a MongoDB `mode: cdc` export whose `load:` keys the view (key columns, or the default `pk: auto` that resolves to `_id`) and whose collection gets `_id` values of a second BSON type after a baseline of one, at the stream open or on the change",
        codes: &[codes::SOURCE_ID_TYPES_MIXED],
        body: Body::External(External { file: "tests/live/live_clickhouse_load.rs", test: "a_stream_of_two_id_types_is_refused_and_walked_out" }),
    };
    SabotageRefusalInitCdcNameTaken => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_init_cdc_name_taken",
        what: "RIVET_INIT_CDC_NAME_TAKEN: `rivet init -o` for a CDC table whose checkpoint already exists (the config that wrote it moved aside) or whose checkpoint or destination another config in the directory names; refused twice writing nothing, `-o <other>.yaml` writes a scaffold that runs",
        codes: &[codes::INIT_CDC_NAME_TAKEN],
        body: Body::External(External { file: "tests/live/live_init_delta.rs", test: "init_over_a_taken_cdc_checkpoint_is_refused_twice_and_another_name_runs_mysql" }),
    };
    SabotageRefusalInitNothingExportable => {
        matrix: Sabotage,
        id: "refusal_init_nothing_exportable",
        what: "RIVET_INIT_NOTHING_EXPORTABLE: `rivet init` whose scaffold leaves out every table it found (a CDC init of tables whose names fail the `table:` identifier gate on any engine, an Oracle CDC init of tables LogMiner cannot mine, or a MongoDB init of collections that fail the gate, one table or a schema); refused writing nothing, naming each table and its reason, and another `--mode` (or `--include` of a table it can export) writes a scaffold that runs",
        codes: &[codes::INIT_NOTHING_EXPORTABLE],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_init_refusals.rs", body: "an_init_of_nothing_exportable_is_refused_and_walked_out", stem: "an_init_of_nothing_exportable_is_refused_and_walked_out" }),
    };
    SabotageRefusalInitConfigExists => {
        matrix: Sabotage,
        id: "refusal_init_config_exists",
        what: "RIVET_INIT_CONFIG_EXISTS: `rivet init -o <path>` over a config already at the path; the scaffold is written only beside it (`-o <new-path>`) or after the old one is moved aside",
        codes: &[codes::INIT_CONFIG_EXISTS],
        body: Body::External(External { file: "tests/live/live_init_refusals.rs", test: "init_over_an_existing_config_is_refused_and_walked_out" }),
    };
    SabotageRefusalDestPrefixModeMismatch => {
        matrix: Sabotage,
        id: "refusal_dest_prefix_mode_mismatch",
        what: "RIVET_DEST_PREFIX_MODE_MISMATCH: an export whose destination prefix already holds a manifest of the other mode (a batch export over a CDC prefix, or the reverse); the export runs only from its own prefix",
        codes: &[codes::DEST_PREFIX_MODE_MISMATCH],
        body: Body::External(External { file: "tests/live/live_source_refusals.rs", test: "a_prefix_of_the_other_mode_is_refused_and_walked_out" }),
    };
    SabotageRefusalDestPrefixForeignExport => {
        matrix: Sabotage,
        also: &[Matrix::FailLoud],
        id: "refusal_dest_prefix_foreign_export",
        what: "RIVET_DEST_PREFIX_FOREIGN_EXPORT: `--resume` of an export whose destination prefix holds the manifest of another export",
        codes: &[codes::DEST_PREFIX_FOREIGN_EXPORT],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_operator_contract.rs", body: "resume_over_another_exports_prefix_is_refused", stem: "resume_over_another_exports_prefix_is_refused" }),
    };
    SabotageRefusalLoadSplitGenerationsMixed => {
        matrix: Sabotage,
        id: "refusal_load_split_generations_mixed",
        what: "RIVET_LOAD_SPLIT_GENERATIONS_MIXED: a Full load over a `--pool --split` prefix whose parts span more than one split generation (a plain snapshot beside split units, two bottom or top windows, or interior bounds that do not tile); the load runs only from a fresh prefix or after the stale generation is cleared",
        codes: &[codes::LOAD_SPLIT_GENERATIONS_MIXED],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_load_of_two_split_generations_is_refused_and_walked_out" }),
    };
    SabotageRefusalLoadSpecMissing => {
        matrix: Sabotage,
        id: "refusal_load_spec_missing",
        what: "RIVET_LOAD_SPEC_MISSING: `rivet load` for an export whose column types no run recorded in the state DB; the load runs only after `rivet run` for that export",
        codes: &[codes::LOAD_SPEC_MISSING],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_load_without_recorded_types_is_refused_and_walked_out" }),
    };
    SabotageEditDestinationPathCursorStoredBeforeDestinationsWereRecorded => {
        matrix: Sabotage,
        id: "edit_destination_path_cursor_stored_before_destinations_were_recorded",
        what: "a cursor (incremental; MongoDB `resume`) whose row holds no destination (`export_state.destination` NULL, as rivet 0.31 and earlier wrote it): a run with the config unchanged continues and records where it delivers, and a destination moved after that is refused twice (RIVET_STATE_CURSOR_DESTINATION_MISMATCH)",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination", stem: "a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination" }),
    };
    SabotageEditDestinationPathUnfinishedCheckpoint => {
        matrix: Sabotage,
        id: "edit_destination_path_unfinished_checkpoint",
        what: "`destination.path` edited between two runs with no reset, an unfinished range-checkpoint run: the run delivers the source, every source id declared once where the config now points, and `validate` passes",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_unfinished_run_whose_destination_path_is_edited_delivers_the_source", stem: "an_unfinished_run_whose_destination_path_is_edited_delivers_the_source" }),
    };
    SabotageEditFormatIncremental => {
        matrix: Sabotage,
        id: "edit_format_incremental",
        what: "`format` (parquet to csv) edited between two runs with no reset, an incremental export that ran once and has three new source rows (MongoDB: a `resume: true` export): refused twice (RIVET_STATE_CURSOR_DESTINATION_MISMATCH); the format restored continues, `state reset` over the emptied destination delivers the source as csv, `state reset-chunks` and `state accept` leave the refusal",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_incremental_export_whose_format_is_edited_is_refused_and_walked_out", stem: "an_incremental_export_whose_format_is_edited_is_refused_and_walked_out" }),
    };
    SabotageEditFormatUnfinishedCheckpoint => {
        matrix: Sabotage,
        id: "edit_format_unfinished_checkpoint",
        what: "`format` (parquet to csv) edited between two runs with no reset, an unfinished range-checkpoint run whose parts are parquet: refused twice (RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH); the format restored finishes the run, `state reset-chunks` starts a full pass as csv, `state reset` and `rivet run --resume` leave the refusal",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out", stem: "an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out" }),
    };
    SabotageEditFormatUnfinishedCheckpointRefusedTwice => {
        matrix: Sabotage,
        id: "edit_format_unfinished_checkpoint_refused_twice",
        what: "the same edit under an unfinished range-checkpoint run, refused twice and nothing walked: the cell a Postgres state grades whole (a walk of more than one remedy applies its first only there)",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_unfinished_run_whose_format_is_edited_is_refused_twice", stem: "an_unfinished_run_whose_format_is_edited_is_refused_twice" }),
    };
    SabotageEditCompressionIncremental => {
        matrix: Sabotage,
        id: "edit_compression_incremental",
        what: "`compression` (the default to gzip) edited between two runs with no reset, an incremental export that ran once and has three new source rows: the run continues, every source id declared once, and `validate` passes",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_incremental_export_whose_compression_is_edited_delivers_the_source", stem: "an_incremental_export_whose_compression_is_edited_delivers_the_source" }),
    };
    SabotageEditTuningIncremental => {
        matrix: Sabotage,
        id: "edit_tuning_incremental",
        what: "`tuning.batch_size: 2` and `max_file_size: 1KB` added between two runs with no reset, an incremental export that ran once and has sixty new source rows: the run continues in more than one part, every source id declared once, and `validate` passes",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_incremental_export_whose_tuning_is_edited_delivers_the_source", stem: "an_incremental_export_whose_tuning_is_edited_delivers_the_source" }),
    };
    SabotageEditDestinationPathFull => {
        matrix: Sabotage,
        id: "edit_destination_path_full",
        what: "the destination path of a `mode: full` export edited between two runs with no reset: the run is a full pass delivered to the new path, every source key declared once there, and `validate` passes",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_full_export_whose_destination_path_is_edited_delivers_the_source", stem: "a_full_export_whose_destination_path_is_edited_delivers_the_source" }),
    };
    SabotageEditExportAddedThenRemoved => {
        matrix: Sabotage,
        id: "edit_export_added_then_removed",
        what: "a second export added to the config beside an incremental one that ran once, and removed again one run later, with no reset: the first export continues through both edits with every source id declared once and `validate` passes; the added export is delivered whole while it is in the config and its files are left as they were once it is gone",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_export_added_beside_an_incremental_one_and_removed_delivers_the_source", stem: "an_export_added_beside_an_incremental_one_and_removed_delivers_the_source" }),
    };
    SabotageEditQueryColumnAddedThenRemovedClickhouse => {
        matrix: Sabotage,
        id: "edit_query_column_added_then_removed_clickhouse",
        what: "an incremental export by column list loaded into ClickHouse, its change log already there: a column the source gains changes nothing until the query names it, then lands for the rows exported since, and rows exported before keep NULL there whatever the source holds; the column dropped at the source fails the run, the load gets nothing new, and once the query forgets it the loaded rows equal the source",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_query_column_added_then_removed_loads_the_source_into_the_warehouse", stem: "a_query_column_added_then_removed_loads_the_source_into_the_warehouse" }),
    };
    SabotageSourceColumnWidenedClickhouse => {
        matrix: Sabotage,
        id: "source_column_widened_clickhouse",
        what: "a source column widened from 32 to 64 bits between two loaded runs of an incremental export into ClickHouse: the load is refused on every attempt (RIVET_LOAD_TARGET_OBJECT_CONFLICT, exit 5) with the warehouse untouched, `rivet validate` leaves the refusal, and the `ALTER TABLE ... MODIFY COLUMN` the refusal prints, run as printed, lets the load deliver the source, a value past 32 bits included",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened", stem: "a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened" }),
    };
    SabotageSourceColumnWidenedBeforeTheLogClickhouse => {
        matrix: Sabotage,
        id: "source_column_widened_before_the_log_clickhouse",
        what: "a source column widened from 32 to 64 bits after the first loaded run of an incremental export into ClickHouse, so the next load is the one that turns the table into a change log: it is refused on every attempt (RIVET_LOAD_TARGET_OBJECT_CONFLICT, exit 5) with the table still under its name, `rivet validate` leaves the refusal, and the `ALTER TABLE ... MODIFY COLUMN` the refusal prints, run as printed, lets the load deliver the source, a value past 32 bits included",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched", stem: "a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched" }),
    };
    SabotageSourceColumnWidenedKeysetClickhouse => {
        matrix: Sabotage,
        id: "source_column_widened_keyset_clickhouse",
        what: "a source column widened from 32 to 64 bits between two loaded runs of a `keyset_incremental` export into ClickHouse, whose change log sorts by nothing: the load is refused on every attempt (RIVET_LOAD_TARGET_OBJECT_CONFLICT, exit 5) with the warehouse untouched, `rivet validate` leaves the refusal, and the `ALTER TABLE ... MODIFY COLUMN` the refusal prints, run as printed, lets the load deliver the source, a value past 32 bits included",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened", stem: "a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened" }),
    };
    SabotageEqualCursorVersionsClickhouse => {
        matrix: Sabotage,
        id: "equal_cursor_versions_clickhouse",
        what: "every row changed at the source under its old cursor value (the cursor is the key: `cursor_column`, `keyset_incremental`, a MongoDB `resume` export), then `state reset` and a whole pass loaded into the ClickHouse log that already holds the rows, twice: the view serves the source's values after the load and after ClickHouse merges the log's parts, and a later delta is added to them",
        codes: &[],
        needs: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one", stem: "a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one" }),
    };
    SabotageEditDestinationStore => {
        matrix: Sabotage,
        id: "edit_destination_store",
        what: "the destination moved to another store (local to s3) between two runs with no reset, an incremental export that ran once: refused twice (RIVET_STATE_CURSOR_DESTINATION_MISMATCH); `state reset-chunks` leaves the refusal and `state reset` delivers the source into the bucket",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "an_incremental_export_moved_to_another_store_is_refused_and_walked_out_postgres" }),
    };
    SabotageVersionsNewThenOld => {
        matrix: Sabotage,
        id: "versions_new_then_old",
        what: "this build runs an export, then the previous release (`RIVET_PREV_RELEASE_BIN`, through `Rig::as_previous_release`) runs it on the same state and prefix: the old binary delivers the source or refuses by code, and this build then delivers the source and `validate` passes; SQLite state, and a scratch database of the cell's own when the pass grades Postgres state",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "the_previous_release_after_this_build_delivers_or_refuses", stem: "the_previous_release_after_this_build_delivers_or_refuses" }),
    };
    SabotageVersionsTakeTurns => {
        matrix: Sabotage,
        id: "versions_take_turns",
        what: "the previous release and this build take turns on one export (old, new, old, new; a job still pinned old during a rolling upgrade), the source growing between turns: the old binary delivers first, each later turn delivers the source or refuses by code, and this build delivers last",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "the_two_releases_taking_turns_deliver_or_refuse", stem: "the_two_releases_taking_turns_deliver_or_refuse" }),
    };
    SabotageVersionsNewBesideLiveOld => {
        matrix: Sabotage,
        id: "versions_new_beside_live_old",
        what: "this build starts 700 ms into a live incremental run of the previous release, on a state the old binary created: each delivers or refuses by code, and this build then delivers the source",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses", stem: "this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses" }),
    };
    SabotageVersionsOldAgainAfterNewRefusedBesideIt => {
        matrix: Sabotage,
        id: "versions_old_again_after_new_refused_beside_it",
        what: "the previous release holds its run lease, paused after its first fetch, on a Postgres state of its older schema (a database of the cell's own) while this build runs the export: this build stops by RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN with the schema unchanged, the paused run delivers, the previous release runs again on that state and delivers (no RIVET_STATE_SCHEMA_NEWER); beside a `state_lease` row the cell holds the refusal is walked out of: refused twice, `rivet state reset` refused the same way, and `give --lock-wait the seconds it needs` waits for the row to go, migrates the state and delivers, then this build delivers again",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "the_previous_release_runs_again_after_this_build_was_refused_beside_it_on_postgres_state_postgres" }),
    };
    SabotageExhaustDestinationVolumeFull => {
        matrix: Sabotage,
        id: "exhaust_destination_volume_full",
        what: "the volume under the local destination of a live run filled once the run has committed a part (`TinyVolume`: a 4 MB volume of the cell's own): the run delivers or fails loudly, every run into the full volume fails loudly, and with the space back a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly", stem: "a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly" }),
    };
    SabotageExhaustStateVolumeFull => {
        matrix: Sabotage,
        id: "exhaust_state_volume_full",
        what: "the volume under the SQLite state of a live run filled once the run has committed a part: the run delivers or fails loudly, so does every run while it is full, and with the space back a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_run_whose_state_volume_fills_up_delivers_or_fails_loudly", stem: "a_run_whose_state_volume_fills_up_delivers_or_fails_loudly" }),
    };
    SabotageCrashRunningRowsClosed => {
        matrix: Sabotage,
        id: "crash_running_rows_closed",
        what: "a run that resumes nothing (`mode: full`) crashed after its part (`RIVET_TEST_PANIC_AT=after_file_write`) leaves its `running` rows; the next run, holding the export's run lease, closes them `interrupted` in run_status and export_metrics and delivers the source",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_crashed_runs_rows_are_closed_by_the_next", stem: "a_crashed_runs_rows_are_closed_by_the_next" }),
    };
    SabotageExhaustOpenFiles => {
        matrix: Sabotage,
        id: "exhaust_open_files",
        what: "every run capped at 8 open files (`RLIMIT_NOFILE`, `Rig::open_files`) fails loudly, never by a crash, and a run without the cap then delivers the source and `validate` passes; the cells of the other engines run on the SQLite state, since a Postgres state puts the PostgreSQL client, the open defect of the postgres cell, into every run",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers", stem: "a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers" }),
    };
    SabotageExhaustMemoryCap => {
        matrix: Sabotage,
        id: "exhaust_memory_cap",
        what: "a run under a memory cap below what its batches need",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_run_out_of_memory_leaves_no_success_and_the_next_delivers", stem: "a_run_out_of_memory_leaves_no_success_and_the_next_delivers" }),
    };
    SabotageDdlColumnDropped => {
        matrix: Sabotage,
        id: "ddl_column_dropped",
        what: "a column dropped from the table (MongoDB: a field unset in every document) of a live range-checkpoint run once it has committed a part, the statement back before the run ends: the run delivers or fails loudly, and a run then delivers the source as it is now and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_column_dropped_under_a_live_run_delivers_or_fails_loudly", stem: "a_column_dropped_under_a_live_run_delivers_or_fails_loudly" }),
    };
    SabotageDdlColumnRetyped => {
        matrix: Sabotage,
        id: "ddl_column_retyped",
        what: "a column of the table of a live range-checkpoint run retyped (INT to text; MongoDB: a field of every document, text to INT) once it has committed a part; Oracle refuses that change on a column that holds values (ORA-01439), so its run meets the refused statement: the run delivers or fails loudly, and a run then delivers the source as it is now and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_column_retyped_under_a_live_run_delivers_or_fails_loudly", stem: "a_column_retyped_under_a_live_run_delivers_or_fails_loudly" }),
    };
    SabotageDdlTableDropped => {
        matrix: Sabotage,
        id: "ddl_table_dropped",
        what: "the table (MongoDB: the collection) of a live range-checkpoint run dropped once it has committed a part: the run delivers or fails loudly, every run of the dropped table fails loudly, and with the table there again holding the rows it held a run delivers the source and `validate` passes",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_table_dropped_under_a_live_run_delivers_or_fails_loudly", stem: "a_table_dropped_under_a_live_run_delivers_or_fails_loudly" }),
    };
    SabotageDdlTableDroppedAfterDelivery => {
        matrix: Sabotage,
        id: "ddl_table_dropped_after_delivery",
        what: "the collection of a MongoDB export dropped only after its run delivered and exited 0 (a run that cannot be paced): the run is graded against the collection put back with the documents it held, never against the one that is gone",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_collection_dropped_after_its_run_delivered_is_graded_against_it_put_back_mongo" }),
    };
    SabotageDdlTableDroppedBeforeAKeysetPage => {
        matrix: Sabotage,
        id: "ddl_table_dropped_before_a_keyset_page",
        what: "the collection of a MongoDB export dropped while a wire proxy holds a later keyset page (the find then returns 0 documents with no error): the run is refused RIVET_SOURCE_COLLECTION_NOT_FOUND naming the drop, leaves the marker and manifests of the run before it as they were, and with the collection put back a run delivers the source",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_collection_dropped_before_a_keyset_page_is_refused_by_code_mongo" }),
    };
    SabotageDdlTableDroppedBeforeAFullScan => {
        matrix: Sabotage,
        id: "ddl_table_dropped_before_a_full_scan",
        what: "the collection of a MongoDB export dropped while a wire proxy holds its full-scan find: the run is refused RIVET_SOURCE_COLLECTION_NOT_FOUND naming the drop, leaves the marker and manifests of the run before it as they were, and with the collection put back a run delivers the source",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_collection_dropped_before_a_full_scan_is_refused_by_code_mongo" }),
    };
    SabotageDdlTableDroppedBeforeAnIdRangeRead => {
        matrix: Sabotage,
        id: "ddl_table_dropped_before_an_id_range_read",
        what: "the collection of a parallel MongoDB export dropped while a wire proxy holds every worker's `_id`-range find: the run is refused RIVET_SOURCE_COLLECTION_NOT_FOUND naming the drop, leaves the marker and manifests of the run before it as they were, and with the collection put back a run delivers the source",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_collection_dropped_before_an_id_range_read_is_refused_by_code_mongo" }),
    };
    SabotageDdlTableCreatedAgainUnderAKeysetPage => {
        matrix: Sabotage,
        id: "ddl_table_created_again_under_a_keyset_page",
        what: "a MongoDB keyset export whose collection is dropped and created again with the same documents (a new UUID) while a wire proxy holds a later page: the run is refused RIVET_SOURCE_COLLECTION_NOT_FOUND naming the change although the page returned documents",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_collection_created_again_under_a_later_keyset_page_is_refused_by_code_mongo" }),
    };
    SabotageDdlTableCreatedAgainUnderAFullScan => {
        matrix: Sabotage,
        id: "ddl_table_created_again_under_a_full_scan",
        what: "a MongoDB full-scan export whose collection is dropped and created again with the same documents while a wire proxy holds the find: the run is refused RIVET_SOURCE_COLLECTION_NOT_FOUND naming the change, leaves the previous marker and manifests as they were",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_collection_created_again_under_a_full_scan_is_refused_by_code_mongo" }),
    };
    SabotageDdlTableCreatedAgainUnderAnIdRangeRead => {
        matrix: Sabotage,
        id: "ddl_table_created_again_under_an_id_range_read",
        what: "a parallel MongoDB export whose collection is dropped and created again while a wire proxy holds every worker's `_id`-range find: the run is refused RIVET_SOURCE_COLLECTION_NOT_FOUND naming the change, leaves the previous marker and manifests as they were",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_collection_created_again_under_an_id_range_read_is_refused_by_code_mongo" }),
    };
    SabotageDdlTableCreatedAgainBeforeTheWorkersConnect => {
        matrix: Sabotage,
        id: "ddl_table_created_again_before_the_workers_connect",
        what: "a parallel MongoDB export whose collection is dropped and created again while a wire proxy holds the run's `$sample` of `_id` boundaries: every worker reads under the UUID the run pinned, so the run is refused RIVET_SOURCE_COLLECTION_NOT_FOUND instead of a worker pinning the new collection",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_collection_created_again_before_the_workers_connect_is_refused_by_code_mongo" }),
    };
    SabotageDdlTableCreatedAgainAfterARefusedResume => {
        matrix: Sabotage,
        id: "ddl_table_created_again_after_a_refused_resume",
        what: "a resumable keyset MongoDB export refused after its first page because its collection was dropped and created again with other `_id`s: the next run is refused by the code of the stored progress until `rivet state reset`, then delivers exactly the new collection, never exit 0 over zero rows from the old anchor",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage.rs", test: "a_collection_created_again_with_other_ids_after_a_refused_resume_is_read_whole_mongo" }),
    };
    SabotageHostileText => {
        matrix: Sabotage,
        id: "hostile_text",
        what: "text with a NUL (where the engine stores one: not PostgreSQL), control characters, quotes and a backslash, characters outside the basic plane, right-to-left text and the empty string; each value alone in a table of its own, exported whole twice: both runs deliver it as the source holds it (the default oracle compares the value) and `validate` passes, or both fail loudly",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "hostile_text_is_delivered_or_fails_loudly", stem: "hostile_text_is_delivered_or_fails_loudly" }),
    };
    SabotageHostileBytes => {
        matrix: Sabotage,
        id: "hostile_bytes",
        what: "bytes that are not UTF-8 (00 FF FE 80, and none at all) in a binary column, and in a single-byte text column on MySQL and SQL Server; each value alone in a table of its own, exported whole twice: both runs deliver it as the source holds it (the default oracle compares the value) and `validate` passes, or both fail loudly",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "bytes_that_are_not_utf8_are_delivered_or_fail_loudly", stem: "bytes_that_are_not_utf8_are_delivered_or_fail_loudly" }),
    };
    SabotageHostileHugeCell => {
        matrix: Sabotage,
        id: "hostile_huge_cell",
        what: "one text cell of 8 MB; each value alone in a table of its own, exported whole twice: both runs deliver it as the source holds it (the default oracle compares the value) and `validate` passes, or both fail loudly",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_huge_cell_is_delivered_or_fails_loudly", stem: "a_huge_cell_is_delivered_or_fails_loudly" }),
    };
    SabotageHostileNumbers => {
        matrix: Sabotage,
        id: "hostile_numbers",
        what: "the ends of each integer, decimal and float type, NaN and the infinities; each value alone in a table of its own, exported whole twice: both runs deliver it as the source holds it (the default oracle compares the value) and `validate` passes, or both fail loudly",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "the_ends_of_each_numeric_type_are_delivered_or_fail_loudly", stem: "the_ends_of_each_numeric_type_are_delivered_or_fail_loudly" }),
    };
    SabotageHostileDates => {
        matrix: Sabotage,
        id: "hostile_dates",
        what: "the first and last moment of each date and timestamp type, and PostgreSQL's `infinity`; each value alone in a table of its own, exported whole twice: both runs deliver it as the source holds it (the default oracle compares the value) and `validate` passes, or both fail loudly",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "the_ends_of_each_date_type_are_delivered_or_fail_loudly", stem: "the_ends_of_each_date_type_are_delivered_or_fail_loudly" }),
    };
    SabotageClockStateAheadIncremental => {
        matrix: Sabotage,
        id: "clock_state_ahead_incremental",
        what: "an incremental export ran once and every run its state records (run_status, export_metrics) is dated 2099, as after the host clock stepped back or a run on a host whose clock ran fast; three more source rows: the run delivers the source or refuses by code, and a delivered export validates",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses", stem: "an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses" }),
    };
    SabotageClockStateAheadUnfinished => {
        matrix: Sabotage,
        id: "clock_state_ahead_unfinished",
        what: "an unfinished range-checkpoint run whose `running` rows and chunk_run row are dated 2099: the next run delivers the source or refuses by code, and a delivered export validates",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses", stem: "an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses" }),
    };
    SabotageClockProcessUnderASteppedClock => {
        matrix: Sabotage,
        id: "clock_process_under_a_stepped_clock",
        what: "two runs of one export, the second under a clock set before the first's",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage.rs", body: "a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses", stem: "a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses" }),
    };
    SabotageLoadWarehouseAway => {
        matrix: Sabotage,
        id: "load_warehouse_away",
        what: "the warehouse taken away under a live `rivet load` (connection cut at three points of what a load sends or is answered, what the cut load left kept or dropped): the load fails loudly, and with the warehouse back the next one delivers the source, after a table whose rename was not answered is refused and dropped",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_load_refusals.rs", test: "a_load_whose_warehouse_goes_away_fails_and_the_next_one_delivers" }),
    };
    SabotageSignalAtSnapshotOpen => {
        matrix: Sabotage,
        id: "signal_at_snapshot_open",
        what: "SIGKILL, SIGTERM and SIGINT at the one park point the signal rows do not use: `pg_after_snapshot_open` (RIVET_TEST_PAUSE_AT, a snapshot open and nothing read)",
        codes: &[],
        body: Body::External(External { file: "tests/live/live_sabotage_ops.rs", test: "a_run_stopped_with_its_snapshot_open_is_taken_over_by_the_next_run" }),
    };
    SabotageSigkillFullFirstPartStaged => {
        matrix: Sabotage,
        id: "sigkill_full_first_part_staged",
        what: "SIGKILL of a `mode: full` run parked with its first part staged and none committed: the stop is not a success, `validate` exits 3 (RIVET_VERIFY_DELIVERY_UNFINISHED) and the next plain run delivers the source (a 600 s lease on a Postgres state, so the takeover is the dead owner's)",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run", stem: "a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run" }),
    };
    SabotageSigkillIncrementalFirstPartStaged => {
        matrix: Sabotage,
        id: "sigkill_incremental_first_part_staged",
        what: "SIGKILL of a `mode: incremental` run parked with its first part staged and none committed: the stop is not a success, `validate` exits 3 (RIVET_VERIFY_DELIVERY_UNFINISHED) and the next plain run delivers the source (a 600 s lease on a Postgres state, so the takeover is the dead owner's)",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run", stem: "a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run" }),
    };
    SabotageSigkillRangeFirstPartStaged => {
        matrix: Sabotage,
        id: "sigkill_range_first_part_staged",
        what: "SIGKILL of a checkpointed range-chunk run parked with its first part staged and none committed: the stop is not a success, `validate` exits 3 (RIVET_VERIFY_DELIVERY_UNFINISHED) and the next plain run delivers the source (a 600 s lease on a Postgres state, so the takeover is the dead owner's)",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run", stem: "a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run" }),
    };
    SabotageSigkillRangeAPartCommitted => {
        matrix: Sabotage,
        id: "sigkill_range_a_part_committed",
        what: "SIGKILL of a checkpointed range-chunk run parked with one part committed and the next staged: the stop is not a success, `validate` exits 3 (RIVET_VERIFY_DELIVERY_UNFINISHED) and the next plain run delivers the source (a 600 s lease on a Postgres state, so the takeover is the dead owner's)",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run", stem: "a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run" }),
    };
    SabotageSigkillKeysetFirstPartStaged => {
        matrix: Sabotage,
        id: "sigkill_keyset_first_part_staged",
        what: "SIGKILL of a checkpointed keyset run parked with its first part staged and none committed: the stop is not a success, `validate` exits 3 (RIVET_VERIFY_DELIVERY_UNFINISHED) and the next plain run delivers the source (a 600 s lease on a Postgres state, so the takeover is the dead owner's)",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run", stem: "a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run" }),
    };
    SabotageSigkillKeysetAPartCommitted => {
        matrix: Sabotage,
        id: "sigkill_keyset_a_part_committed",
        what: "SIGKILL of a checkpointed keyset run parked with one part committed and the next staged: the stop is not a success, `validate` exits 3 (RIVET_VERIFY_DELIVERY_UNFINISHED) and the next plain run delivers the source (a 600 s lease on a Postgres state, so the takeover is the dead owner's)",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run", stem: "a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run" }),
    };
    SabotageGracefulFullFirstPartStaged => {
        matrix: Sabotage,
        id: "graceful_full_first_part_staged",
        what: "SIGTERM and SIGINT of a `mode: full` run parked with its first part staged and none committed: each ends in the signal or an exit of the class table, leaves no `_SUCCESS`, the next run delivers, and nothing is left that the SIGKILL of the same point does not leave",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill", stem: "a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill" }),
    };
    SabotageGracefulIncrementalFirstPartStaged => {
        matrix: Sabotage,
        id: "graceful_incremental_first_part_staged",
        what: "SIGTERM and SIGINT of a `mode: incremental` run parked with its first part staged and none committed: each ends in the signal or an exit of the class table, leaves no `_SUCCESS`, the next run delivers, and nothing is left that the SIGKILL of the same point does not leave",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill", stem: "a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill" }),
    };
    SabotageGracefulRangeFirstPartStaged => {
        matrix: Sabotage,
        id: "graceful_range_first_part_staged",
        what: "SIGTERM and SIGINT of a checkpointed range-chunk run parked with its first part staged and none committed: each ends in the signal or an exit of the class table, leaves no `_SUCCESS`, the next run delivers, and nothing is left that the SIGKILL of the same point does not leave",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill", stem: "a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill" }),
    };
    SabotageGracefulRangeAPartCommitted => {
        matrix: Sabotage,
        id: "graceful_range_a_part_committed",
        what: "SIGTERM and SIGINT of a checkpointed range-chunk run parked with one part committed and the next staged: each ends in the signal or an exit of the class table, leaves no `_SUCCESS`, the next run delivers, and nothing is left that the SIGKILL of the same point does not leave",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill", stem: "a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill" }),
    };
    SabotageGracefulKeysetFirstPartStaged => {
        matrix: Sabotage,
        id: "graceful_keyset_first_part_staged",
        what: "SIGTERM and SIGINT of a checkpointed keyset run parked with its first part staged and none committed: each ends in the signal or an exit of the class table, leaves no `_SUCCESS`, the next run delivers, and nothing is left that the SIGKILL of the same point does not leave",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill", stem: "a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill" }),
    };
    SabotageGracefulKeysetAPartCommitted => {
        matrix: Sabotage,
        id: "graceful_keyset_a_part_committed",
        what: "SIGTERM and SIGINT of a checkpointed keyset run parked with one part committed and the next staged: each ends in the signal or an exit of the class table, leaves no `_SUCCESS`, the next run delivers, and nothing is left that the SIGKILL of the same point does not leave",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill", stem: "a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill" }),
    };
    SabotageDeadOwnerOnAnotherHost => {
        matrix: Sabotage,
        id: "dead_owner_on_another_host",
        what: "the run lease of a killed range run naming an owner on a host that is gone, and then one in another container under this host name (Postgres state): the run is refused twice, and waiting the lease out delivers the source",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers", stem: "a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers" }),
    };
    SabotageDeadOwnerPidReused => {
        matrix: Sabotage,
        id: "dead_owner_pid_reused",
        what: "the run lease of a killed range run whose owner's pid is alive again as an unrelated process (Postgres state): the run is refused twice, and waiting the lease out delivers the source",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers", stem: "a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers" }),
    };
    SabotageDeadRunClosedByTheOperator => {
        matrix: Sabotage,
        id: "dead_run_closed_by_the_operator",
        what: "a `mode: full` run dies with parts published and `rivet state finish-run` closes its row: the next full run still removes those parts, and the destination holds the source once",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/property_no_debris_after_stop_published.rs", body: "a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run", stem: "a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run" }),
    };
    SabotageDeadRunClosedWhileItsFolderWasAway => {
        matrix: Sabotage,
        id: "dead_run_closed_while_its_folder_was_away",
        what: "a `mode: full` run dies with parts published and the next run fails because the local destination is away: once the folder is back the next full run removes those parts, and the destination holds the source once",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/property_no_debris_after_stop_published.rs", body: "a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run", stem: "a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run" }),
    };
    SabotageManifestWriteFailedAfterTheParts => {
        matrix: Sabotage,
        id: "manifest_write_failed_after_the_parts",
        what: "a `mode: full` run writes its parts and its manifest write fails, so no manifest names them: the next full run removes those parts, and the destination holds the source once",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/property_no_debris_after_stop_published.rs", body: "a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run", stem: "a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run" }),
    };
    SabotageDeadRunClosedByATimeWindowRun => {
        matrix: Sabotage,
        id: "dead_run_closed_by_a_time_window_run",
        what: "a `mode: full` run dies with parts published and a `mode: time_window` run of the export, which keeps them, closes its row: the next full run still removes those parts and keeps the delivery of the window",
        codes: &[],
        needs: TIME_WINDOW,
        body: Body::LiveSource(LiveBody { file: "tests/live/property_no_debris_after_stop_published.rs", body: "a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run", stem: "a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run" }),
    };
    SabotageSigkillCdcStream => {
        matrix: Sabotage,
        id: "sigkill_cdc_stream",
        what: "SIGKILL of a `mode: cdc` run mid-drain: the next run closes the gap and the slot, capture position or checkpoint has one owner",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_cdc_held.rs", body: "a_killed_cdc_run_is_taken_over_by_the_next_one", stem: "a_killed_cdc_run_is_taken_over_by_the_next_one" }),
    };
    SabotageGracefulCdcStream => {
        matrix: Sabotage,
        id: "graceful_cdc_stream",
        what: "SIGTERM and SIGINT of a `mode: cdc` run mid-drain, held to the SIGKILL of the same point",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_cdc_held.rs", body: "a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill", stem: "a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill" }),
    };
    SabotageStopParallelRunner => {
        matrix: Sabotage,
        id: "stop_parallel_runner",
        what: "a stop of a `parallel: N` range or keyset run and of MongoDB's parallel scan, by SIGKILL and gracefully",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill", stem: "a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill" }),
    };
    SabotageStopAfterTheCommit => {
        matrix: Sabotage,
        id: "stop_after_the_commit",
        what: "a stop between a committed part and the manifest, between the manifest and `_SUCCESS`, and between `_SUCCESS` and the end of the run, by SIGKILL and gracefully (the after_file_write, after_manifest_update, manifest_before_success_marker and after_cursor_commit points)",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill", stem: "a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill" }),
    };
    SabotageStopAfterTheLastChunk => {
        matrix: Sabotage,
        id: "stop_after_the_last_chunk",
        what: "a stop once the last chunk or keyset page is committed and the run is not finished, by SIGKILL and gracefully (the after_chunk_complete and keyset_after_data_complete points)",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill", stem: "a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill" }),
    };
    SabotageDeadOwnerStateCopiedElsewhere => {
        matrix: Sabotage,
        id: "dead_owner_state_copied_elsewhere",
        what: "the SQLite state and destination of a killed run copied to another working directory, then run there",
        codes: &[],
        body: Body::LiveSource(LiveBody { file: "tests/live/live_sabotage_ops.rs", body: "a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses", stem: "a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses" }),
    };
    CrossConfigDestLocalOneFile => {
        matrix: CrossConfig,
        id: "dest_local_one_file",
        what: "`destination: local` over a PostgreSQL query: one Parquet file with every row, counted by rivet's reader and by DuckDB",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_destination_parity.rs",
            test: "local_destination_produces_one_parquet_with_all_rows",
        }),
    };
    CrossConfigDestGcs => {
        matrix: CrossConfig,
        id: "dest_gcs",
        what: "`destination: gcs` (fake-gcs-server): the bucket holds every source row, counted by rivet's reader and by DuckDB; a SQL engine writes one part",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_config.rs",
            body: "a_gcs_destination_holds_every_row",
            stem: "stand_dest_gcs",
        }),
    };
    CrossConfigDestS3 => {
        matrix: CrossConfig,
        id: "dest_s3",
        what: "`destination: s3` (MinIO): the bucket holds every source row, counted by rivet's reader and by DuckDB; a SQL engine writes one part",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_config.rs",
            body: "an_s3_destination_holds_every_row",
            stem: "stand_dest_s3",
        }),
    };
    CrossConfigFormatParquetTypesPg => {
        matrix: CrossConfig,
        id: "format_parquet_types_pg",
        what: "`format: parquet` over the PostgreSQL type matrix: each column has its Arrow type, and the anchor values read back",
        codes: &[],
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "pg_golden_full_type_matrix_schema_coverage",
        }),
    };
    CrossConfigFormatParquetTypesMysql => {
        matrix: CrossConfig,
        id: "format_parquet_types_mysql",
        what: "`format: parquet` over the MySQL type matrix: each column has its Arrow type, and the anchor values read back",
        codes: &[],
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "mysql_golden_full_type_matrix_schema_coverage",
        }),
    };
    CrossConfigFormatCsv => {
        matrix: CrossConfig,
        id: "format_csv",
        what: "`format: csv`: the run writes CSV files alone and they hold each key once",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_config.rs",
            body: "a_csv_export_holds_every_key",
            stem: "stand_format_csv",
        }),
    };
    CrossConfigFormatCsvDecimalsPostgres => {
        matrix: CrossConfig,
        id: "format_csv_decimals_postgres",
        what: "`format: csv` over the PostgreSQL type matrix: four rows under a header, decimals as text at their scale",
        codes: &[],
        body: Body::External(External {
            file: "tests/type_roundtrip/csv_roundtrip.rs",
            test: "postgres_type_matrix_csv_decimal_and_row_count",
        }),
    };
    CrossConfigFormatCsvDecimalsMysql => {
        matrix: CrossConfig,
        id: "format_csv_decimals_mysql",
        what: "`format: csv` over the MySQL type matrix: decimals as text at their scale",
        codes: &[],
        body: Body::External(External {
            file: "tests/type_roundtrip/csv_roundtrip.rs",
            test: "mysql_type_matrix_csv_decimal_text_preserved",
        }),
    };
    CrossConfigCompressionCodecs => {
        matrix: CrossConfig,
        id: "compression_codecs",
        what: "`compression:` zstd, snappy, gzip and none: every column chunk is stored under that codec and DuckDB reads each key once",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_config.rs",
            body: "every_codec_is_written_and_read_back",
            stem: "stand_compression_codecs",
        }),
    };
    CrossConfigCompressionCodecsValuesPostgres => {
        matrix: CrossConfig,
        id: "compression_codecs_values_postgres",
        what: "each codec over the PostgreSQL type matrix: DuckDB reads the same decimal sums and row count",
        codes: &[],
        body: Body::External(External {
            file: "tests/type_roundtrip/compression_matrix.rs",
            test: "duckdb_validates_postgres_parquet_compression_codecs",
        }),
    };
    CrossConfigMetaColumns => {
        matrix: CrossConfig,
        id: "meta_columns",
        what: "`meta_columns:` adds `_rivet_exported_at` and a `_rivet_row_hash` that differs on every row; a SQL engine exports its type matrix, which holds a timestamp with a time zone",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_config.rs",
            body: "meta_columns_land_and_tell_rows_apart",
            stem: "stand_meta_columns",
        }),
    };
    CrossConfigReconcile => {
        matrix: CrossConfig,
        id: "reconcile",
        what: "`run --reconcile` reports a match and exits 0; on a SQL engine `rivet reconcile` matches every chunk window and its report names what it compared (MongoDB records no windows)",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_config.rs",
            body: "reconcile_agrees_with_the_source",
            stem: "reconcile_agrees_with_the_source",
        }),
    };
    CrossConfigParallelRangePostgres => {
        matrix: CrossConfig,
        id: "parallel_range_postgres",
        what: "`parallel: 4` over a PostgreSQL range export: each id lands exactly once",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_performance_smoke.rs",
            test: "task_9_2_chunked_parallelism_exports_all_rows_without_duplicates",
        }),
    };
    CrossConfigOlderTuningKeys => {
        matrix: CrossConfig,
        id: "older_tuning_keys",
        what: "a config that still names the removed tuning keys and `source.environment` delivers every row, and the run says once for each key what to write instead",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_config.rs",
            body: "an_older_tuning_runs_in_todays_settings",
            stem: "stand_older_tuning",
        }),
    };
    CrossConfigSettingPastItsBound => {
        matrix: CrossConfig,
        id: "setting_past_its_bound",
        what: "a size in megabytes past what rivet can compute with, and more than 64 parallel workers, are refused by code before the source is opened; 0.34.0 took each of them",
        codes: &[codes::CONFIG_VALUE_OUT_OF_RANGE],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_config.rs",
            body: "a_setting_past_its_bound_is_refused",
            stem: "stand_setting_past_its_bound",
        }),
    };
    CrossConfigLowMemoryThreshold => {
        matrix: CrossConfig,
        id: "low_memory_threshold",
        what: "a parallel range export whose config names a memory threshold no process fits in ends and delivers every row; 0.34.0 waited without end",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_config.rs",
            body: "a_low_memory_threshold_never_holds_a_parallel_run",
            stem: "stand_low_memory_threshold",
        }),
    };
    CrossConfigWideRowsAfterNarrowOnes => {
        matrix: CrossConfig,
        id: "wide_rows_after_narrow_ones",
        what: "a table of 600 short rows and then 32,000 rows of 4,000 bytes, no tuning set: every row arrives and the run's peak memory stays under 140 MB",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/batch_memory_policy.rs",
            body: "wide_rows_after_narrow_ones_do_not_pile_up",
            stem: "wide_rows_after_narrow_ones",
        }),
    };
    CrossConfigRowGroupMemory => {
        matrix: CrossConfig,
        id: "row_group_ends_at_the_writer_memory",
        what: "3,000 rows of 4,000 distinct bytes under `target_row_group_mb: 1` are written in row groups of under 3 MB, and every row arrives; a row count alone put 4 MB and more in a group",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/batch_memory_policy.rs",
            body: "a_row_group_ends_at_the_writer_memory",
            stem: "row_group_ends_at_the_writer_memory",
        }),
    };
    CrossConfigCrossDbParity => {
        matrix: CrossConfig,
        id: "cross_db_parity",
        what: "one seed exports to the same rows from every SQL engine, in `mode: full` and `mode: chunked`; an empty table writes no part.",
        codes: &[],
        needs: CHUNKED,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cross_db_parity.rs",
            body: "one_seed_exports_alike",
            stem: "one_seed_exports_alike",
        }),
    };
    CrossConfigPartitionByEveryEntryPoint => {
        matrix: CrossConfig,
        id: "partition_by_every_entry_point",
        what: "`rivet apply <config>`, with `--pool` and with `--parallel-export-processes`, delivers the partition tree `rivet run` delivers",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_entry_points_run_set.rs",
            body: "every_apply_form_partitions_like_run",
            stem: "apply_forms_partition_like_run",
        }),
    };
    CrossConfigSealedPlanOfPartitionByRefused => {
        matrix: CrossConfig,
        id: "sealed_plan_of_partition_by_refused",
        what: "`rivet plan --output` of a `partition_by` export is refused and writes no artifact; `rivet apply` of the printed preview is refused before any write and names `rivet apply <config.yaml>`, which delivers the tree",
        codes: &[],
        needs: PARTITIONS,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_entry_points_run_set.rs",
            body: "a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works",
            stem: "a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works",
        }),
    };
    CrossConfigSealedPlanOfPartitionByRefusedOffline => {
        matrix: CrossConfig,
        id: "sealed_plan_of_partition_by_refused_offline",
        what: "a plan that still holds the `{partition}` token is refused before a source or a destination is opened",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/job/execute.rs",
            test: "a_plan_with_an_unexpanded_partition_token_is_refused_before_any_write",
        }),
    };
    CrossConfigStdoutUnderChildProcesses => {
        matrix: CrossConfig,
        id: "stdout_under_child_processes",
        what: "`destination: stdout` beside a local export with `--parallel-export-processes` delivers what the serial run delivers, in CSV byte for byte and in Parquet id for id, and says why it runs in-process",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_entry_points_run_set.rs",
            body: "stdout_survives_child_processes",
            stem: "stdout_survives_child_processes",
        }),
    };
    CrossConfigIncrementalSettle => {
        matrix: CrossConfig,
        id: "incremental_settle",
        what: "`settle:` on another column than the cursor: a settled row above a still-settling key waits for it, so no row is skipped",
        codes: &[],
        needs: INCREMENTAL,
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_incremental_settle.rs",
            body: "settle_on_another_column_never_skips_an_out_of_order_row",
            stem: "settle_on_another_column_never_skips_an_out_of_order_row",
        }),
    };
    CrossConfigQueryTextNonAscii => {
        matrix: CrossConfig,
        id: "query_text_non_ascii",
        what: "`query:` that opens with non-ASCII text does what its ASCII spelling does: a SQL engine delivers the rows and the literal, MongoDB refuses a hand-written query in either spelling",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_non_ascii_query.rs",
            body: "a_query_opening_with_non_ascii_text_reads_like_its_ascii_spelling",
            stem: "a_query_opening_with_non_ascii_text_reads_like_its_ascii_spelling",
        }),
    };
    CrossConfigConfigVarSubstitution => {
        matrix: CrossConfig,
        id: "config_var_substitution",
        what: "`${VAR}` in `query:` is replaced from the parameters",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/export.rs",
            test: "resolve_query_inline_with_params_substitutes_vars",
        }),
    };
    CrossConfigConfigVarSubstitutionStrictUnset => {
        matrix: CrossConfig,
        id: "config_var_substitution_strict_unset",
        what: "`${VAR}` in `query:` that neither a parameter nor the environment sets is an error",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/export.rs",
            test: "resolve_query_inline_missing_var_returns_error",
        }),
    };
    CrossConfigConfigQueryFromFile => {
        matrix: CrossConfig,
        id: "config_query_from_file",
        what: "`query_file:` is read from beside the config and its `${VAR}` are replaced",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/export.rs",
            test: "resolve_query_file_with_params_substitutes",
        }),
    };
    CrossConfigExportsInTurnShareConnections => {
        matrix: CrossConfig,
        id: "exports_in_turn_share_connections",
        what: "three exports of one config that run in turn open no more source connections than one export does, and deliver every source row",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cdc_source_connections.rs",
            body: "exports_in_turn_open_no_connection_of_their_own",
            stem: "exports_in_turn_open_no_connection_of_their_own",
        }),
    };
    CrossConfigChecksShareConnections => {
        matrix: CrossConfig,
        id: "checks_share_connections",
        what: "a check of three exports of one config opens no source connection for each of them",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_cdc_source_connections.rs",
            body: "a_check_opens_no_connection_for_each_export",
            stem: "a_check_opens_no_connection_for_each_export",
        }),
    };
    CrossConfigPlainExportOnAPostgresState => {
        matrix: CrossConfig,
        id: "plain_export_on_a_postgres_state",
        what: "a plain export whose state is on a PostgreSQL server judges its columns against the recorded ones, on the first run and on the next, and delivers every source row",
        codes: &[],
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_state_backend.rs",
            body: "a_plain_export_judges_its_columns_on_a_postgres_state",
            stem: "a_plain_export_judges_its_columns_on_a_postgres_state",
        }),
    };
    TypeLedgerNativeTypes => {
        matrix: TypeFidelity,
        id: "ledger_native_types",
        what: "docs/type-capability-matrix.yaml has a row for every native type the engine delivers without an override (`EngineTypes::native_types`), read off the golden type table that is generated from it. MongoDB has no typed column and names none.",
        codes: &[],
        oracle: "independent",
        body: Body::LiveSource(LiveBody {
            file: "tests/live/live_type_fidelity.rs",
            body: "the_type_ledger_has_every_native_type_the_engine_delivers",
            stem: "the_type_ledger_holds_every_native_type",
        }),
    };
    TypePgPaymentDecimals => {
        matrix: TypeFidelity,
        id: "pg_payment_decimals",
        what: "PostgreSQL: `numeric(18,2)` payments sum to the exact total and are stored as Decimal128",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "golden_decimal_payments_exact_sums_and_decimal128_types",
        }),
    };
    TypeMysqlPaymentDecimals => {
        matrix: TypeFidelity,
        id: "mysql_payment_decimals",
        what: "MySQL: `decimal(18,2)` payments sum to the exact total and are stored as Decimal128",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "mysql_golden_decimal_payments_exact_sums_and_decimal128_types",
        }),
    };
    TypeMssqlDecimalScaleAfterANullBatch => {
        matrix: TypeFidelity,
        id: "mssql_decimal_scale_after_a_null_batch",
        what: "SQL Server: a decimal keeps its declared scale when its first batch holds only NULL",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/roast_mssql_decimal_scale.rs",
            test: "roast_mssql_decimal_scale_survives_all_null_first_batch",
        }),
    };
    TypePgUuidBytes => {
        matrix: TypeFidelity,
        id: "pg_uuid_bytes",
        what: "PostgreSQL: a `uuid` is 16 fixed bytes in canonical order",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "golden_uuid_fixed_size_binary_roundtrip_canonical_bytes",
        }),
    };
    TypeMysqlUuidInText => {
        matrix: TypeFidelity,
        id: "mysql_uuid_in_text",
        what: "MySQL: a uuid kept in `char(36)` stays the lower-case text it was written as",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "mysql_golden_uuid_varchar_utf8_expected_canonical_lower",
        }),
    };
    TypePgNaiveAndZonedTimestamps => {
        matrix: TypeFidelity,
        id: "pg_naive_and_zoned_timestamps",
        what: "PostgreSQL: `timestamp` and `timestamptz` keep their microseconds, one with no zone and one in UTC",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "golden_timestamps_naive_vs_timestamptz_parquet_microsecond_semantics",
        }),
    };
    TypeMysqlDatetimeAndTimestamp => {
        matrix: TypeFidelity,
        id: "mysql_datetime_and_timestamp",
        what: "MySQL: `datetime` and `timestamp` keep their microseconds, one with no zone and one in UTC",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "mysql_golden_datetime_vs_timestamp_parquet_microsecond_semantics",
        }),
    };
    TypeMssqlDatetimeoffsetInstant => {
        matrix: TypeFidelity,
        id: "mssql_datetimeoffset_instant",
        what: "SQL Server: a `datetimeoffset` with an offset is delivered as its UTC instant",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/roast_mssql_decimal_scale.rs",
            test: "mssql_batch_datetimeoffset_exports_the_utc_instant",
        }),
    };
    TypePgByteaBytes => {
        matrix: TypeFidelity,
        id: "pg_bytea_bytes",
        what: "PostgreSQL: a `bytea` with every awkward byte is delivered byte for byte",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "golden_bytea_exact_binary_roundtrip",
        }),
    };
    TypeMysqlFixedBinary => {
        matrix: TypeFidelity,
        id: "mysql_fixed_binary",
        what: "MySQL: `binary(4)` is Arrow Binary, not text",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live_type_golden.rs",
            test: "mysql_golden_fixed_binary_four_is_arrow_binary_not_utf8",
        }),
    };
    TypePgJsonSourceBytes => {
        matrix: TypeFidelity,
        id: "pg_json_source_bytes",
        what: "PostgreSQL: a `json` column keeps the source's own bytes, key order and spacing included",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/roast_pg_json_fidelity.rs",
            test: "roast_pg_json_column_preserves_source_bytes_through_parquet",
        }),
    };
    TypeMysqlJsonContent => {
        matrix: TypeFidelity,
        id: "mysql_json_content",
        what: "MySQL: a `json` document keeps its content through the edge values",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/type_roundtrip/edge_cases.rs",
            test: "mysql_edge_json_content_round_trip",
        }),
    };
    TypePgTextExtremes => {
        matrix: TypeFidelity,
        id: "pg_text_extremes",
        what: "PostgreSQL: empty, blank, 100 KB and non-ASCII text round-trips",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/type_roundtrip/edge_cases.rs",
            test: "pg_edge_string_extremes_round_trip",
        }),
    };
    TypeMysqlTextExtremes => {
        matrix: TypeFidelity,
        id: "mysql_text_extremes",
        what: "MySQL: empty, blank, 100 KB and non-ASCII text round-trips",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/type_roundtrip/edge_cases.rs",
            test: "mysql_edge_string_extremes_round_trip",
        }),
    };
    TypePgNullProfile => {
        matrix: TypeFidelity,
        id: "pg_null_profile",
        what: "PostgreSQL: every column of the type table holds as many NULLs in Parquet as in the source",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/type_roundtrip/duckdb_load.rs",
            test: "duckdb_pg_matrix_per_column_null_profile_matches_source",
        }),
    };
    TypeMysqlNullProfile => {
        matrix: TypeFidelity,
        id: "mysql_null_profile",
        what: "MySQL: every column of the type table holds as many NULLs in Parquet as in the source",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/type_roundtrip/duckdb_load.rs",
            test: "duckdb_mysql_matrix_per_column_null_profile_matches_source",
        }),
    };
    TypeMssqlTypeTable => {
        matrix: TypeFidelity,
        id: "mssql_type_table",
        what: "SQL Server: DuckDB reads every column of the type table with its type and its values",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/type_roundtrip/duckdb_load.rs",
            test: "duckdb_validates_mssql_type_matrix_parquet",
        }),
    };
    TypeOracleOwnRendering => {
        matrix: TypeFidelity,
        id: "oracle_own_rendering",
        what: "Oracle: a full export of every type equals the database's own rendering of each value",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_oracle.rs",
            test: "oracle_full_export_matches_the_databases_own_rendering_for_every_type",
        }),
    };
    TypePgArrayColumns => {
        matrix: TypeFidelity,
        id: "pg_array_columns",
        what: "PostgreSQL: an array is an Arrow List and each element reaches the value checksum; no other engine has an array column",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_keyset.rs",
            test: "array_columns_reach_the_value_checksum",
        }),
    };
    TypeMongoDocumentVerbatim => {
        matrix: TypeFidelity,
        id: "mongo_document_verbatim",
        what: "MongoDB: the `document` column is the extended JSON of the stored document, a large int64, a decimal128 and a nested value included",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_mongo.rs",
            test: "mongo_batch_type_fidelity_document_is_verbatim_extjson",
        }),
    };
    TypeMongoIdObjectidAndString => {
        matrix: TypeFidelity,
        id: "mongo_id_objectid_and_string",
        what: "MongoDB: an ObjectId `_id` and a string `_id` are delivered as written, read in parallel",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_mongo.rs",
            test: "mongo_batch_parallel_objectid_and_string_id",
        }),
    };
    TypeMongoFlatIdLabel => {
        matrix: TypeFidelity,
        id: "mongo_flat_id_label",
        what: "MongoDB: the flat `_id` column's `rivet.native_type` and `rivet.fidelity` name the BSON types the collection holds, in batch and CDC parts",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_mongo.rs",
            test: "mongo_batch_flat_id_is_labelled_by_the_bson_types_the_collection_holds",
        }),
    };
    WarehouseStandardScalarsBigquery => {
        matrix: WarehouseLoad,
        id: "standard_scalars_bigquery",
        what: "BigQuery: bool, integers, floats, date, text, binary and enum resolve to their native type and a plain load reads that type",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_standard_scalars_ok",
        }),
    };
    WarehouseUint64Bigquery => {
        matrix: WarehouseLoad,
        id: "uint64_bigquery",
        what: "BigQuery: an unsigned 64-bit integer is declared NUMERIC, with a warning that a plain load reads INT64",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_uint64_recommends_numeric_warns_overflow",
        }),
    };
    WarehouseUint64Snowflake => {
        matrix: WarehouseLoad,
        id: "uint64_snowflake",
        what: "Snowflake: the largest unsigned 64-bit MySQL integer lands whole as NUMBER through the `decimal(20,0)` override",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/type_roundtrip/snowflake_load.rs",
            test: "snowflake_validates_mysql_uint64_overflow_survives_via_decimal_override",
        }),
    };
    WarehouseNativeOnClickhouse => {
        matrix: WarehouseLoad,
        id: "native_on_clickhouse",
        what: "ClickHouse: an unsigned 64-bit integer and a naive timestamp need no recovery cast",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/tests/all_types_oracle.rs",
            test: "clickhouse_holds_uint64_and_naive_timestamp_natively",
        }),
    };
    WarehouseNativeOnDuckdb => {
        matrix: WarehouseLoad,
        id: "native_on_duckdb",
        what: "DuckDB: JSON, uuid, unsigned 64-bit, naive timestamp and list columns are read as their native type",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "duckdb_reads_everything_natively",
        }),
    };
    WarehouseNativeNamesDuckdb => {
        matrix: WarehouseLoad,
        id: "native_names_duckdb",
        what: "DuckDB: JSON, uuid, unsigned 64-bit, decimal and list columns are named as DuckDB spells them",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "duckdb_native_type_names",
        }),
    };
    WarehouseDecimalNumericBigquery => {
        matrix: WarehouseLoad,
        id: "decimal_numeric_bigquery",
        what: "BigQuery: a decimal that fits NUMERIC is NUMERIC",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_decimal_within_numeric_is_numeric",
        }),
    };
    WarehouseDecimalCeilingBigquery => {
        matrix: WarehouseLoad,
        id: "decimal_ceiling_bigquery",
        what: "BigQuery: a decimal past BIGNUMERIC's precision, scale or whole digits is refused at the exact limit",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_decimal_limit_boundaries",
        }),
    };
    WarehouseDecimalCeilingDuckdb => {
        matrix: WarehouseLoad,
        id: "decimal_ceiling_duckdb",
        what: "DuckDB: a decimal past 38 digits is reported as read as DOUBLE, with no cast that claims to recover it",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "duckdb_decimal_over_38_autoloads_as_double_not_a_false_native_decimal",
        }),
    };
    WarehouseDecimalCeilingSnowflake => {
        matrix: WarehouseLoad,
        id: "decimal_ceiling_snowflake",
        what: "Snowflake: a decimal past 38 digits is refused",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "snowflake_decimal_over_38_fails_not_falsely_ok",
        }),
    };
    WarehouseDecimalCeilingClickhouse => {
        matrix: WarehouseLoad,
        id: "decimal_ceiling_clickhouse",
        what: "ClickHouse: a decimal past 76 digits is refused",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "clickhouse_decimal_over_76_fails",
        }),
    };
    WarehouseDecimalNegativeScale => {
        matrix: WarehouseLoad,
        id: "decimal_negative_scale",
        what: "Every warehouse: a decimal with a negative scale is refused by BigQuery and widened with a warning by the others",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "decimal_negative_scale_is_handled_not_dropped_per_target",
        }),
    };
    WarehouseRecoveryCastsSnowflake => {
        matrix: WarehouseLoad,
        id: "recovery_casts_snowflake",
        what: "Snowflake: uuid, time, naive timestamp and list columns name the type a plain load reads and the cast that recovers the native one",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "snowflake_autoload_degradations_and_native_casts",
        }),
    };
    WarehouseTimeClickhouse => {
        matrix: WarehouseLoad,
        id: "time_clickhouse",
        what: "ClickHouse: a time of day is declared as decimal seconds, a plain load reads Int64",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "clickhouse_time_loads_as_decimal_seconds_of_day",
        }),
    };
    WarehouseNaiveTimestampBigquery => {
        matrix: WarehouseLoad,
        id: "naive_timestamp_bigquery",
        what: "BigQuery: a naive timestamp is declared DATETIME, a plain load reads TIMESTAMP",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_naive_timestamp_is_datetime_native_timestamp_autoload",
        }),
    };
    WarehouseTzTimestampBigquery => {
        matrix: WarehouseLoad,
        id: "tz_timestamp_bigquery",
        what: "BigQuery: a timestamp with a zone is TIMESTAMP both declared and in a plain load",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_tz_timestamp_is_timestamp_ok",
        }),
    };
    WarehouseNanosecondDuckdb => {
        matrix: WarehouseLoad,
        id: "nanosecond_duckdb",
        what: "DuckDB: a nanosecond timestamp is TIMESTAMP_NS",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "duckdb_nanosecond_timestamp_is_native_timestamp_ns",
        }),
    };
    WarehouseNanosecondBigquery => {
        matrix: WarehouseLoad,
        id: "nanosecond_bigquery",
        what: "BigQuery: a nanosecond timestamp is read as INT64",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_nanosecond_timestamp_autoloads_as_int64",
        }),
    };
    WarehouseNanosecondSnowflake => {
        matrix: WarehouseLoad,
        id: "nanosecond_snowflake",
        what: "Snowflake: a nanosecond timestamp is read as NUMBER and recovered at scale 9",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "snowflake_nanosecond_timestamp_recovers_losslessly_at_scale_9",
        }),
    };
    WarehouseNanosecondClickhouse => {
        matrix: WarehouseLoad,
        id: "nanosecond_clickhouse",
        what: "ClickHouse: a nanosecond timestamp is DateTime64(9)",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "clickhouse_nanosecond_timestamp_is_datetime64_9",
        }),
    };
    WarehouseJsonAsText => {
        matrix: WarehouseLoad,
        id: "json_as_text",
        what: "BigQuery and Snowflake: a JSON document lands as text, and as JSON or VARIANT only where `columns:` declares the column `json`",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "json_lands_as_text_and_as_the_warehouses_own_type_only_when_declared",
        }),
    };
    WarehouseHeldJsonClash => {
        matrix: WarehouseLoad,
        id: "held_json_clash",
        what: "a table whose column is JSON while the load writes text, or the other way round → RIVET_LOAD_TARGET_OBJECT_CONFLICT (exit 5) before any write, with both ways on; a whole-table load replaces the column",
        codes: &[codes::LOAD_TARGET_OBJECT_CONFLICT],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_json_column_of_the_other_form_stops_a_load_that_adds_rows",
        }),
    };
    WarehouseUuidBigquery => {
        matrix: WarehouseLoad,
        id: "uuid_bigquery",
        what: "BigQuery: a uuid lands as BYTES, with the TO_HEX hint",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_uuid_lands_as_the_bytes_it_autoloads_as",
        }),
    };
    WarehouseListBigquery => {
        matrix: WarehouseLoad,
        id: "list_bigquery",
        what: "BigQuery: a list is declared as the ARRAY<STRUCT<item T>> a load accepts, never as REPEATED",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_list_declares_loadable_array_struct_item_ddl",
        }),
    };
    WarehouseEnumSnowflake => {
        matrix: WarehouseLoad,
        id: "enum_snowflake",
        what: "Snowflake: an enum label is text both declared and in a plain load",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "snowflake_enum_autoloads_as_text",
        }),
    };
    WarehouseEnumClickhouse => {
        matrix: WarehouseLoad,
        id: "enum_clickhouse",
        what: "ClickHouse: an enum label is text both declared and in a plain load",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "clickhouse_enum_autoloads_as_text",
        }),
    };
    WarehouseUnsupportedBigquery => {
        matrix: WarehouseLoad,
        id: "unsupported_bigquery",
        what: "BigQuery: a source type with no mapping is a refused column, not a panic",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "bq_unsupported_is_fail_row_not_panic",
        }),
    };
    WarehouseRecoveryIsNamedOrRefused => {
        matrix: WarehouseLoad,
        id: "recovery_is_named_or_refused",
        what: "Every warehouse: a type a plain load degrades carries a cast or a note, a refused type advertises no cast",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/tests/all_types_oracle.rs",
            test: "resolver_remediation_contract_holds_across_all_targets",
        }),
    };
    WarehouseInterval => {
        matrix: WarehouseLoad,
        id: "interval",
        what: "Every warehouse: an interval has a text or native type and is never refused",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "interval_resolves_to_a_text_or_native_type_per_target",
        }),
    };
    WarehouseListOfUnsupported => {
        matrix: WarehouseLoad,
        id: "list_of_unsupported",
        what: "Every warehouse: a list whose element has no mapping is a refused column",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-core/src/types/target.rs",
            test: "list_of_unsupported_element_fails_on_every_target",
        }),
    };
    CdcTypeUint64 => {
        matrix: CdcTypeFidelity,
        id: "uint64",
        what: "MySQL: an unsigned 64-bit integer past the signed range builds in an unsigned column, a BIT(64) value with its top bit set included",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "crates/rivet-source-mysql/src/mysql/cell_fix.rs",
            test: "a_bit64_value_with_the_top_bit_builds_in_an_unsigned_column",
        }),
    };
    CdcTypeEnum => {
        matrix: CdcTypeFidelity,
        id: "enum",
        what: "MySQL: an enum captured from another database is its label, not its wire index",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "cdc_cross_database_enum_enriches_from_the_tables_own_schema",
        }),
    };
    CdcTypeEnumSetLabelText => {
        matrix: CdcTypeFidelity,
        id: "enum_set_label_text",
        what: "MySQL: ENUM and SET labels with escapes, control characters and 4-byte characters are the stored labels; a label only the catalog can supply is refused, never a question mark",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_mbt.rs",
            test: "mysql_cdc_enum_set_labels_match_the_snapshot",
        }),
    };
    CdcTypeList => {
        matrix: CdcTypeFidelity,
        id: "list",
        what: "PostgreSQL: a multi-dimensional array is refused, never a flat list of NULLs",
        codes: &[],
        oracle: "fail_loud",
        body: Body::External(External {
            file: "crates/rivet-source-pg/src/source/postgres/cdc/decode.rs",
            test: "multidim_array_literal_is_refused_not_flattened_to_bogus_nulls",
        }),
    };
    CdcTypePgBitStrings => {
        matrix: CdcTypeFidelity,
        id: "pg_bit_strings",
        what: "PostgreSQL: bit and bit varying and their arrays are the server's text in batch and in the stream",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_value_parity.rs",
            test: "postgres_batch_and_cdc_deliver_bit_strings_alike",
        }),
    };
    CdcTypeMssqlMoney => {
        matrix: CdcTypeFidelity,
        id: "mssql_money",
        what: "SQL Server: MONEY and SMALLMONEY are exact over their whole range, past 2^53 scaled units included",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_money_values_survive_batch_and_cdc",
        }),
    };
    CdcTypeMysqlTimeNegativeFraction => {
        matrix: CdcTypeFidelity,
        id: "mysql_time_negative_fraction",
        what: "MySQL: a negative TIME(1) or TIME(2) with a fraction is the stored duration, as MySQL's own text",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_mbt.rs",
            test: "mysql_cdc_negative_time_fraction_matches_the_snapshot",
        }),
    };
    CdcTypeMysqlTimePastADay => {
        matrix: CdcTypeFidelity,
        id: "mysql_time_past_aday",
        what: "MySQL: a TIME of 24 hours or more, or negative past a day, is the stored duration, as MySQL's own text",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_mbt.rs",
            test: "mysql_cdc_time_past_a_day_matches_the_source",
        }),
    };
    CdcTypeMysqlTimeBesideANegativeFraction => {
        matrix: CdcTypeFidelity,
        id: "mysql_time_beside_anegative_fraction",
        what: "MySQL: the TIME values next to a negative fraction decode alike in the stream and in the source",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_mbt.rs",
            test: "mysql_cdc_time_values_beside_a_negative_fraction_match_the_source",
        }),
    };
    CdcTypePgNonUtcDatabase => {
        matrix: CdcTypeFidelity,
        id: "pg_non_utc_database",
        what: "PostgreSQL: a timestamp keeps its UTC instant when the database's time zone is not UTC",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "pg_cdc_non_utc_database_timezone_matches_batch",
        }),
    };
    CdcTypeMysqlNonUtcServer => {
        matrix: CdcTypeFidelity,
        id: "mysql_non_utc_server",
        what: "MySQL: a TIMESTAMP keeps its UTC instant when the server's time zone is not UTC",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "cdc_non_utc_server_timezone_matches_batch_and_utc_instant",
        }),
    };
    CdcTypeMssqlDatetimeoffset => {
        matrix: CdcTypeFidelity,
        id: "mssql_datetimeoffset",
        what: "SQL Server: a datetimeoffset keeps its UTC instant",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_cdc_datetimeoffset_value_is_preserved",
        }),
    };
    CdcTypeOracleNonUtcSession => {
        matrix: CdcTypeFidelity,
        id: "oracle_non_utc_session",
        what: "Oracle: a timestamp keeps its UTC instant when the session's time zone is not UTC",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_non_utc_session_matches_batch",
        }),
    };
    CdcTypeMysqlDatetimeAsText => {
        matrix: CdcTypeFidelity,
        id: "mysql_datetime_as_text",
        what: "MySQL: a DATETIME or TIMESTAMP column declared `text` is the batch text byte for byte",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc.rs",
            test: "mysql_cdc_a_datetime_or_timestamp_as_text_is_the_batch_text_byte_for_byte",
        }),
    };
    CdcTypeMssqlDatetime2AsText => {
        matrix: CdcTypeFidelity,
        id: "mssql_datetime2_as_text",
        what: "SQL Server: a datetime2 column declared `text` is the server's text in batch, on the baseline and in the stream",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_mssql.rs",
            test: "mssql_a_datetime2_declared_text_is_one_text_on_batch_and_every_cdc_leg",
        }),
    };
    CdcTypeOracleTimestamp9 => {
        matrix: CdcTypeFidelity,
        id: "oracle_timestamp9",
        what: "Oracle: a TIMESTAMP(9) is delivered as batch delivers it, all nine digits",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_cdc_oracledb.rs",
            test: "oracle_cdc_timestamp9_is_delivered_as_batch_delivers_it",
        }),
    };
    CdcTypeMssqlTypedColumnAsText => {
        matrix: CdcTypeFidelity,
        id: "mssql_typed_column_as_text",
        what: "SQL Server: an integer, decimal or money column declared `text` is the server's text on the baseline and in the stream",
        codes: &[],
        oracle: "independent",
        body: Body::External(External {
            file: "tests/live/live_mssql_ns_override.rs",
            test: "a_baseline_and_a_stream_deliver_one_spelling_of_a_text_over_a_typed_column",
        }),
    };
    CdcTypeMssqlTextRefusedOnEveryLeg => {
        matrix: CdcTypeFidelity,
        id: "mssql_text_refused_on_every_leg",
        what: "SQL Server: a date or uniqueidentifier column declared `text`, which batch refuses, is refused by the stream with the same code",
        codes: &[],
        oracle: "fail_loud",
        body: Body::External(External {
            file: "src/pipeline_tests/cdc.rs",
            test: "a_sql_server_stream_text_declaration_is_refused_where_the_batch_refuses_it",
        }),
    };
    CsvTimestampPre1970 => {
        matrix: CsvFidelity,
        id: "timestamp_pre_1970",
        what: "a timestamp before 1970 with a fraction of a second is its own text, never an empty cell",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "pre_1970_subsecond_timestamp_is_not_dropped_to_an_empty_cell",
        }),
    };
    CsvTimestampNaiveVsInstant => {
        matrix: CsvFidelity,
        id: "timestamp_naive_vs_instant",
        what: "a timestamp with a time zone ends in `Z` and one without does not",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "timestamp_marks_instant_utc_but_leaves_naive_bare",
        }),
    };
    CsvNegativeTimeSignedDuration => {
        matrix: CsvFidelity,
        id: "negative_time_signed_duration",
        what: "a negative time, a signed duration in MySQL, has one leading sign and prints its hours past 24 in full",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "negative_time_renders_one_leading_sign_not_a_minus_per_field",
        }),
    };
    CsvFloatNonFinite => {
        matrix: CsvFidelity,
        id: "float_non_finite",
        what: "NaN and the infinities are a literal, never the empty cell a reader takes for NULL",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "float_special_values_emit_literals_not_empty",
        }),
    };
    CsvNullVsEmpty => {
        matrix: CsvFidelity,
        id: "null_vs_empty",
        what: "an empty string is a quoted empty field and a NULL the bare empty field",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "an_empty_string_is_quoted_and_distinct_from_null",
        }),
    };
    CsvBinaryHex => {
        matrix: CsvFidelity,
        id: "binary_hex",
        what: "a binary value is lower-case hex",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "binary_is_written_as_hex",
        }),
    };
    CsvBinaryNullVsEmpty => {
        matrix: CsvFidelity,
        id: "binary_null_vs_empty",
        what: "an empty binary value is a quoted empty field and a NULL the bare empty field",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "an_empty_binary_is_quoted_and_distinct_from_null",
        }),
    };
    CsvUnsupportedTypeFailsLoud => {
        matrix: CsvFidelity,
        id: "unsupported_type_fails_loud",
        what: "a nested list is refused when the writer is made, naming the column",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "csv_rejects_nested_array_columns_loudly",
        }),
    };
    CsvFlatListJsonText => {
        matrix: CsvFidelity,
        id: "flat_list_json_text",
        what: "a flat list of scalars is one JSON array whose elements have the text of their type",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "a_list_of_typed_scalars_renders_each_as_its_scalar_text",
        }),
    };
    CsvFlatListEscaping => {
        matrix: CsvFidelity,
        id: "flat_list_escaping",
        what: "a list of text keeps commas, quotes, NULL elements and empty strings apart",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "a_list_of_text_keeps_commas_quotes_nulls_and_empty_strings_apart",
        }),
    };
    CsvDecimal256PlainText => {
        matrix: CsvFidelity,
        id: "decimal256_plain_text",
        what: "a decimal of more than 38 digits is its exact plain text",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "decimal256_writes_exact_plain_text_beyond_i128",
        }),
    };
    CsvTimestampNanoseconds => {
        matrix: CsvFidelity,
        id: "timestamp_nanoseconds",
        what: "a nanosecond timestamp keeps nine fraction digits, and the `Z` of an instant",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "timestamp_nanos_write_nine_digits_and_z_only_for_an_instant",
        }),
    };
    CsvMssqlDatetimeTextUnchanged => {
        matrix: CsvFidelity,
        id: "mssql_datetime_text_unchanged",
        what: "SQL Server: the date and time columns have six fraction digits, `datetime2(7)` and `datetimeoffset(7)` among them, and nine under a `timestamp_ns` / `timestamp_tz_ns` declaration",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/check_override_wire.rs",
            test: "a_csv_export_of_a_datetime_table_writes_six_digits_and_nine_under_a_nanosecond_declaration_mssql",
        }),
    };
    CsvTemporalOutOfChronoRange => {
        matrix: CsvFidelity,
        id: "temporal_out_of_chrono_range",
        what: "a date past the years chrono can name is refused, never written as an empty cell",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "a_date32_chrono_cannot_name_is_refused_not_written_as_an_empty_cell",
        }),
    };
    CsvDataCellDelimiters => {
        matrix: CsvFidelity,
        id: "data_cell_delimiters",
        what: "commas, quotes and line breaks in the text cells of a batch export are read back by DuckDB as they were stored, with every row",
        codes: &[],
        body: Body::External(External {
            file: "tests/live_differential.rs",
            test: "batch_csv_export_complete_and_escaped_via_duckdb",
        }),
    };
    CsvHeaderColumnName => {
        matrix: CsvFidelity,
        id: "header_column_name",
        what: "a column name with a comma or a quote is quoted in the header",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-delivery/src/format/csv.rs",
            test: "csv_header_quotes_a_column_name_with_a_comma_or_quote",
        }),
    };
    CsvCdcManifestDeclaresTheRealCompression => {
        matrix: CsvFidelity,
        id: "cdc_manifest_declares_the_real_compression",
        what: "the manifest of a CDC export names the compression its CSV part has",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-pipeline/src/pipeline/cdc/sink.rs",
            test: "a_cdc_manifest_declares_the_compression_the_part_actually_has",
        }),
    };
    LoadSpecTimestampLandsBigquery => {
        matrix: LoadSpec,
        id: "timestamp_lands_bigquery",
        what: "BigQuery: a table partitioned by a TIMESTAMP column at every granularity has that partition in its metadata",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_timestamp_partitions_land_at_every_granularity",
        }),
    };
    LoadSpecUnsupportedPartitionSnowflake => {
        matrix: LoadSpec,
        id: "unsupported_partition_snowflake",
        what: "Snowflake: the refusal of a form or column it cannot cluster by names the column and its type; `expiration_days` and `require_filter` are refused",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/plan.rs",
            test: "snowflake_partition_is_a_leading_date_trunc_and_refuses_bigquery_only_forms",
        }),
    };
    LoadSpecUnsupportedPartitionClickhouse => {
        matrix: LoadSpec,
        id: "unsupported_partition_clickhouse",
        what: "ClickHouse: the refusal of a form or column it cannot partition by names the column, its type and why; `expiration_days` and `require_filter` are refused",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/plan.rs",
            test: "clickhouse_partitions_a_date_column_in_every_mode_and_refuses_bigquery_only_forms",
        }),
    };
    LoadSpecDatetimeLandsBigquery => {
        matrix: LoadSpec,
        id: "datetime_lands_bigquery",
        what: "BigQuery: a table partitioned by a DATETIME column at every granularity has that partition in its metadata",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_datetime_partitions_land_at_every_granularity",
        }),
    };
    LoadSpecMonthLandsClickhouse => {
        matrix: LoadSpec,
        id: "month_lands_clickhouse",
        what: "ClickHouse: a full load partitioned by month is partitioned so on the server",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_full_load_into_clickhouse_is_partitioned_by_month_as_declared",
        }),
    };
    LoadSpecDateLandsBigquery => {
        matrix: LoadSpec,
        id: "date_lands_bigquery",
        what: "BigQuery: a table partitioned by a DATE column by day, month and year has that partition in its metadata",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_date_partitions_land_by_day_month_and_year",
        }),
    };
    LoadSpecUnsupportedPartitionBigquery => {
        matrix: LoadSpec,
        id: "unsupported_partition_bigquery",
        what: "BigQuery: the refusal of a column names it, its type and why; a column the export does not have and an unsafe name are refused",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/plan.rs",
            test: "bigquery_partition_refuses_a_form_the_column_type_cannot_take",
        }),
    };
    LoadSpecRangeAndIngestionLandBigquery => {
        matrix: LoadSpec,
        id: "range_and_ingestion_land_bigquery",
        what: "BigQuery: a table loaded with an integer range, or by load time at every granularity, has that partition in its metadata",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_range_and_load_time_partitions_land_as_declared",
        }),
    };
    LoadSpecOneFormPerBlock => {
        matrix: LoadSpec,
        id: "one_form_per_block",
        what: "Every warehouse: a `partition:` block with two forms, a stray granularity, a zero expiry, a reversed or too fine range, or an expiry on a range is refused when the config is read",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/load.rs",
            test: "partition_block_refuses_two_forms_bad_ranges_and_zero_expiry",
        }),
    };
    LoadSpecPerExportOverrideAndNone => {
        matrix: LoadSpec,
        id: "per_export_override_and_none",
        what: "Every warehouse: a per-export `partition:` replaces the top-level one, `none` included",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-config/src/config/load.rs",
            test: "with_override_replaces_some_fields_and_inherits_the_rest",
        }),
    };
    LoadSpecExpirationAndFilterOptionsBigquery => {
        matrix: LoadSpec,
        id: "expiration_and_filter_options_bigquery",
        what: "BigQuery: a full load sets the expiry and the partition filter, changes them in place, and refuses a changed partition key with nothing touched",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_full_load_partitions_by_day_and_keeps_the_options_in_step",
        }),
    };
    LoadSpecChangelogInheritsTheTablePartitionBigquery => {
        matrix: LoadSpec,
        id: "changelog_inherits_the_table_partition_bigquery",
        what: "BigQuery: the change log inherits the partition of the table it grew from, without the partition filter",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_changelog_inherits_the_partition_rivet_gave_the_table",
        }),
    };
    LoadSpecChangelogInheritsTheTablePartitionSnowflake => {
        matrix: LoadSpec,
        id: "changelog_inherits_the_table_partition_snowflake",
        what: "Snowflake: the first delta renames the table to the change log and adds the meta columns",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load-snowflake/src/snowflake.rs",
            test: "adoption_renames_the_table_and_adds_the_meta_columns",
        }),
    };
    LoadSpecChangelogInheritsTheTablePartitionClickhouse => {
        matrix: LoadSpec,
        id: "changelog_inherits_the_table_partition_clickhouse",
        what: "ClickHouse: a partitioned change log serves the latest rows",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_partitioned_incremental_export_into_clickhouse_serves_the_latest_rows",
        }),
    };
    LoadSpecChangelogCreatedByRivetIsPartitionedWithoutAFilterBigquery => {
        matrix: LoadSpec,
        id: "changelog_created_by_rivet_is_partitioned_without_a_filter_bigquery",
        what: "BigQuery: a change log rivet creates is partitioned as declared and never requires a partition filter",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load-bigquery/src/bigquery/tests.rs",
            test: "a_changelog_is_partitioned_like_the_table_but_never_requires_a_filter",
        }),
    };
    LoadSpecChangelogCreatedByRivetIsPartitionedWithoutAFilterSnowflake => {
        matrix: LoadSpec,
        id: "changelog_created_by_rivet_is_partitioned_without_a_filter_snowflake",
        what: "Snowflake: the partition expression leads the clustering key",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load-snowflake/src/snowflake.rs",
            test: "a_partition_expression_leads_the_clustering_key",
        }),
    };
    LoadSpecChangelogCreatedByRivetIsPartitionedWithoutAFilterClickhouse => {
        matrix: LoadSpec,
        id: "changelog_created_by_rivet_is_partitioned_without_a_filter_clickhouse",
        what: "ClickHouse: a CDC log partitioned by a column that moves serves one latest row per key",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_cdc_log_partitioned_by_a_moving_column_serves_one_latest_row_per_key",
        }),
    };
    LoadSpecChangelogKeepsItsShapeUnderTheDefaultsBigquery => {
        matrix: LoadSpec,
        id: "changelog_keeps_its_shape_under_the_defaults_bigquery",
        what: "BigQuery: a change log keeps its shape while no partition or clustering is written",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load-bigquery/src/bigquery/tests.rs",
            test: "changelog_drift_follows_only_a_declared_partition_or_clustering",
        }),
    };
    LoadSpecChangelogKeepsItsShapeUnderTheDefaultsClickhouse => {
        matrix: LoadSpec,
        id: "changelog_keeps_its_shape_under_the_defaults_clickhouse",
        what: "ClickHouse: a change log partitioned otherwise than declared is refused",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load-clickhouse/src/clickhouse/changelog.rs",
            test: "a_change_log_partitioned_otherwise_than_declared_is_refused",
        }),
    };
    LoadSpecChangelogReclusteredInPlace => {
        matrix: LoadSpec,
        id: "changelog_reclustered_in_place",
        what: "BigQuery: a change log is reclustered in place, a changed partition is refused, and `--rebuild-changelog` swaps a repartitioned copy in",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_changelog_follows_a_written_cluster_by_and_repartitions_only_on_rebuild",
        }),
    };
    LoadSpecChangelogPartitionChangeRefusedUntilRebuildClickhouse => {
        matrix: LoadSpec,
        id: "changelog_partition_change_refused_until_rebuild_clickhouse",
        what: "ClickHouse: a changed partition is refused before it touches the change log",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "a_changed_partition_is_refused_before_it_touches_the_change_log",
        }),
    };
    LoadSpecSpanOverTheJobCapRefused => {
        matrix: LoadSpec,
        id: "span_over_the_job_cap_refused",
        what: "BigQuery: one file that spans more partitions than a job may write is refused before any job, naming the file and a granularity that fits",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_partition_batches.rs",
            test: "a_file_spanning_the_whole_history_is_refused_by_name_before_any_job",
        }),
    };
    LoadSpecSpanOverTheJobCapLoadsInBatches => {
        matrix: LoadSpec,
        id: "span_over_the_job_cap_loads_in_batches",
        what: "BigQuery: files that together span more partitions than one job may write are loaded in several jobs",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_partition_batches.rs",
            test: "a_wide_history_read_by_keyset_loads_daily_partitions_in_batches",
        }),
    };
    LoadSpecHourlyLifetimeWarning => {
        matrix: LoadSpec,
        id: "hourly_lifetime_warning",
        what: "BigQuery only: hourly partitions with no expiry of at most 416 days are warned of",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/plan.rs",
            test: "hourly_partitions_outlive_the_table_without_a_short_expiry",
        }),
    };
    LoadSpecSpanBudgetCountsEveryPartThatHasStatistics => {
        matrix: LoadSpec,
        id: "span_budget_counts_every_part_that_has_statistics",
        what: "BigQuery: a part with no statistics does not hide the partition span of the others",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load/src/load/partition_budget.rs",
            test: "a_stats_less_file_does_not_hide_the_other_files_span",
        }),
    };
    LoadSpecChangelogNeverExpiresTheExportStamp => {
        matrix: LoadSpec,
        id: "changelog_never_expires_the_export_stamp",
        what: "BigQuery: a change log partitioned by the export stamp or the load time gets no expiry",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load-bigquery/src/bigquery/tests.rs",
            test: "the_log_never_expires_partitions_on_the_export_stamp",
        }),
    };
    LoadSpecForeignTableRefusalHoldsOnEveryAttemptBigquery => {
        matrix: LoadSpec,
        id: "foreign_table_refusal_holds_on_every_attempt_bigquery",
        what: "BigQuery: a table rivet did not load is refused on every attempt",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_load_refuses_a_table_it_did_not_load_on_every_attempt",
        }),
    };
    LoadSpecForeignTableRefusalHoldsOnEveryAttempt => {
        matrix: LoadSpec,
        id: "foreign_table_refusal_holds_on_every_attempt",
        what: "A refused load does not make a foreign table rivet's own: the next load refuses again",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_refused_load_does_not_make_a_foreign_table_rivets_own",
        }),
    };
    LoadSpecUnwrittenClusterByFollowsTheTable => {
        matrix: LoadSpec,
        id: "unwritten_cluster_by_follows_the_table",
        what: "BigQuery: a full load with no written `cluster_by` keeps the clustering of its table",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_full_load_follows_the_clustering_of_the_table_it_overwrites",
        }),
    };
    LoadSpecWholeTableRunOntoTheViewJoinsTheLogBigquery => {
        matrix: LoadSpec,
        id: "whole_table_run_onto_the_view_joins_the_log_bigquery",
        what: "BigQuery: the first incremental run lands as a table and the first delta starts the change log",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_incremental_first_run_lands_as_a_table_and_the_first_delta_starts_the_changelog",
        }),
    };
    LoadSpecWholeTableRunOntoTheViewJoinsTheLog => {
        matrix: LoadSpec,
        id: "whole_table_run_onto_the_view_joins_the_log",
        what: "Every warehouse: a whole-table incremental run whose name is already the view is appended to the log, never refused",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_whole_table_run_joins_the_log_whenever_the_target_already_exists",
        }),
    };
    LoadSpecFullThenIncrementalAdoptsTheTableBigquery => {
        matrix: LoadSpec,
        id: "full_then_incremental_adopts_the_table_bigquery",
        what: "BigQuery: an export switched from full to incremental adopts its table as the change log and never overwrites it",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_incremental_never_overwrites_an_existing_table_and_adopts_it_as_the_log",
        }),
    };
    LoadSpecFullThenIncrementalAdoptsTheTableClickhouse => {
        matrix: LoadSpec,
        id: "full_then_incremental_adopts_the_table_clickhouse",
        what: "ClickHouse: the first delta adopts the table and the view serves the latest rows",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "an_incremental_export_into_clickhouse_adopts_the_table_and_serves_the_latest_rows",
        }),
    };
    LoadSpecIncrementalOntoAPreExistingTableRefusedBigquery => {
        matrix: LoadSpec,
        id: "incremental_onto_a_pre_existing_table_refused_bigquery",
        what: "BigQuery: a first incremental load onto a table already in the dataset is refused every time",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_incremental_onto_a_table_already_in_the_dataset_is_refused_every_time",
        }),
    };
    LoadSpecIncrementalOntoAPreExistingTableRefused => {
        matrix: LoadSpec,
        id: "incremental_onto_a_pre_existing_table_refused",
        what: "Every warehouse: a table the ledger does not know is not taken over",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_table_rivet_did_not_load_is_not_taken_over",
        }),
    };
    LoadSpecAppendOntoAForeignViewOrLogRefusedEveryCycleBigquery => {
        matrix: LoadSpec,
        id: "append_onto_a_foreign_view_or_log_refused_every_cycle_bigquery",
        what: "BigQuery: an incremental load onto a view or a change log rivet did not load is refused every time",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_load_spec.rs",
            test: "bigquery_incremental_onto_a_view_or_a_log_it_did_not_load_is_refused_every_time",
        }),
    };
    LoadSpecAppendOntoAForeignViewOrLogRefusedEveryCycle => {
        matrix: LoadSpec,
        id: "append_onto_a_foreign_view_or_log_refused_every_cycle",
        what: "Every warehouse: an append onto a view or a change log the ledger does not know is refused on every cycle and writes nothing",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "an_append_refuses_a_foreign_view_or_log_on_every_cycle_and_writes_nothing",
        }),
    };
    LoadSpecOwnViewAndLogFromAnotherStateDbRefusedEveryCycleClickhouse => {
        matrix: LoadSpec,
        id: "own_view_and_log_from_another_state_db_refused_every_cycle_clickhouse",
        what: "ClickHouse: rivet's own view and log met from a state database that never recorded them are refused every cycle",
        codes: &[],
        body: Body::External(External {
            file: "tests/live/live_clickhouse_load.rs",
            test: "an_incremental_load_from_another_state_db_refuses_rivets_own_view_and_log_every_cycle",
        }),
    };
    LoadSpecBufferAppendBesideAForeignBaseRefused => {
        matrix: LoadSpec,
        id: "buffer_append_beside_a_foreign_base_refused",
        what: "A base-and-buffer delta beside a base, or onto a buffer, the ledger does not know is refused",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/driver.rs",
            test: "a_buffer_append_onto_a_base_or_buffer_the_ledger_has_no_record_of_is_refused",
        }),
    };
    LoadSpecViewUnderTheBaseNameRefused => {
        matrix: LoadSpec,
        id: "view_under_the_base_name_refused",
        what: "A base-and-buffer load that meets a view under the base name stops before any write, by code, on every load leg",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_view_under_the_base_name_stops_every_load_leg_with_the_coded_conflict",
        }),
    };
    LoadSpecStaleBufferRefusalLeavesTheBaseForeign => {
        matrix: LoadSpec,
        id: "stale_buffer_refusal_leaves_the_base_foreign",
        what: "The refusal of a stale buffer does not make a foreign base rivet's own",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_stale_buffer_refusal_does_not_make_a_foreign_base_rivets_own",
        }),
    };
    LoadSpecStopBeforeTheWriteIsJournaledRefused => {
        matrix: LoadSpec,
        id: "stop_before_the_write_is_journaled_refused",
        what: "A stop between the ledger read and the first write is journaled as a refusal, so it does not make the table rivet's own",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_stop_between_the_ledger_read_and_the_write_is_journaled_as_a_refusal",
        }),
    };
    LoadSpecOwnershipAskedBeforeTheWritingMarker => {
        matrix: LoadSpec,
        id: "ownership_asked_before_the_writing_marker",
        what: "A load killed at the ownership question leaves no row that claims the table",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_load_killed_while_asking_about_a_foreign_table_leaves_it_foreign",
        }),
    };
    LoadSpecFailedClosingWriteLeavesTheTableForeign => {
        matrix: LoadSpec,
        id: "failed_closing_write_leaves_the_table_foreign",
        what: "A closing ledger write that fails after a refusal leaves the table foreign",
        codes: &[],
        body: Body::External(External {
            file: "src/load_tests/orchestrate.rs",
            test: "a_failed_closing_write_after_a_foreign_refusal_leaves_the_table_foreign",
        }),
    };
    LoadSpecRebuildCarriesTheLogsProperties => {
        matrix: LoadSpec,
        id: "rebuild_carries_the_logs_properties",
        what: "BigQuery: `--rebuild-changelog` carries the log's description, labels, expiry and key, and refuses a log with policies a copy cannot carry",
        codes: &[],
        body: Body::External(External {
            file: "crates/rivet-load-bigquery/src/bigquery/tests.rs",
            test: "a_rebuild_carries_the_logs_properties_and_refuses_the_policies_it_cannot",
        }),
    };
}
