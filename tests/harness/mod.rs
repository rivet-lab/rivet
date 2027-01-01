//! Black-box end-to-end matrix for `rivet load` (ADR-0001).
//!
//! It drives the binary built from this tree (see [`rivet`]) end-to-end and re-reads the warehouse to
//! assert oracles:
//!
//! ```text
//! seed → rivet run/cdc (dest = GCS) → rivet load [--cdc] → BigQuery | Snowflake
//!                                                       └→ oracle: bq/snow query vs source
//! ```
//!
//! Everything is `std::process` + hand-written YAML — no arrow/parquet/db-driver
//! deps. `rivet load` is a free OSS command (no license). These live cells are
//! `#[ignore]`; they need the seeded devbox stack + warehouse creds.
//!
//! Env vars (only the ones a given cell's warehouse needs are required):
//!   RIVET_TEST_GCS_BUCKET         GCS bucket exports stage through
//!   BIGQUERY_TEST_PROJECT         BigQuery project (BigQuery cells)
//!   RIVET_SF_CONNECTION           `snow` connection name the stand's own reader and cleanup use (Snowflake cells)
//!   RIVET_SF_WAREHOUSE / _DATABASE / _SCHEMA / _STORAGE_INTEGRATION
//!   RIVET_SNOWFLAKE_ACCOUNT / _USER / _KEY   the key-pair login the loaded configs carry (_ROLE optional)

#![allow(dead_code)] // stages fill in cell-by-cell; the scaffold lands first.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

/// Why a harness step failed: its words, with the cause after them.
#[derive(Debug)]
pub struct Failed(String);

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl<E: std::error::Error> From<E> for Failed {
    fn from(e: E) -> Self {
        Failed(e.to_string())
    }
}

type Result<T, E = Failed> = std::result::Result<T, E>;

/// Words put before a cause, or in the place of a missing value.
trait Context<T> {
    fn with_context<D: std::fmt::Display>(self, words: impl FnOnce() -> D) -> Result<T>;

    fn context(self, words: &str) -> Result<T>
    where
        Self: Sized,
    {
        self.with_context(|| words.to_string())
    }
}

impl<T, E: Into<Failed>> Context<T> for std::result::Result<T, E> {
    fn with_context<D: std::fmt::Display>(self, words: impl FnOnce() -> D) -> Result<T> {
        self.map_err(|e| Failed(format!("{}: {}", words(), e.into())))
    }
}

impl<T> Context<T> for Option<T> {
    fn with_context<D: std::fmt::Display>(self, words: impl FnOnce() -> D) -> Result<T> {
        self.ok_or_else(|| Failed(words().to_string()))
    }
}

macro_rules! bail {
    ($($words:tt)*) => { return Err(Failed(format!($($words)*))) };
}

macro_rules! ensure {
    ($held:expr, $($words:tt)*) => { if !$held { bail!($($words)*); } };
}

/// The `rivet` these cells grade: the binary cargo built from this tree, or the one `RIVET_BIN_OVERRIDE` names (a release under comparison). Never whatever `rivet` is on PATH: an installed older release there made every cell pass on a tree whose load was broken. The binary and its version are printed once.
fn rivet() -> Command {
    static BIN: LazyLock<std::ffi::OsString> = LazyLock::new(|| {
        let bin = std::env::var_os("RIVET_BIN_OVERRIDE")
            .unwrap_or_else(|| env!("CARGO_BIN_EXE_rivet").into());
        let version = Command::new(&bin)
            .arg("--version")
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_else(|e| format!("not runnable: {e}"));
        eprintln!(
            "warehouse cells grade {} ({version})",
            Path::new(&bin).display()
        );
        bin
    });
    Command::new(&*BIN)
}

// ── Axes (the matrix columns × the mode encoded in the scenario id) ──────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Engine {
    Postgres,
    Mysql,
    Mssql,
    Mongo,
}

impl Engine {
    /// The `source.type` string in a rivet extraction config.
    pub fn source_type(self) -> &'static str {
        match self {
            Engine::Postgres => "postgres",
            Engine::Mysql => "mysql",
            Engine::Mssql => "mssql",
            Engine::Mongo => "mongo",
        }
    }

    /// The engine of this harness for `kind`; Oracle has no lane here.
    pub fn of(kind: rivet::config::SourceType) -> Option<Self> {
        use rivet::config::SourceType;
        match kind {
            SourceType::Postgres => Some(Engine::Postgres),
            SourceType::Mysql => Some(Engine::Mysql),
            SourceType::Mssql => Some(Engine::Mssql),
            SourceType::Mongo => Some(Engine::Mongo),
            SourceType::Oracle => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Batch,
    Cdc,
}

#[path = "../common/registry.rs"]
mod registry;
#[path = "../common/sf_reader.rs"]
mod sf_reader;
#[path = "../common/stand.rs"]
mod stand;
use registry::{stand_bench_db, stand_bq_e2e, stand_container, stand_host_port};

static PG_CLIENT: LazyLock<[&str; 6]> =
    LazyLock::new(|| ["psql", "-U", "rivet", "-d", stand_bench_db(), "-tAc"]);
static MY_CLIENT: LazyLock<[&str; 6]> =
    LazyLock::new(|| ["mysql", "-uroot", "-privet", stand_bench_db(), "-N", "-e"]);
static MY_SCHEMA_QUAL: LazyLock<String> =
    LazyLock::new(|| format!("table_schema='{}' AND ", stand_bench_db()));

/// The PostgreSQL soak lane's slot, minted once per process so the stand sweep can judge its owner.
fn soak_slot() -> String {
    static SLOT: LazyLock<String> =
        LazyLock::new(|| rivet_core::facade::object_name::unique_name("rivet_matrix_soak"));
    SLOT.clone()
}

/// The resolved `(engine, mode)` target — the single home for per-engine truth
/// (batch vs the CDC-enabled instance, its container, seed flags, CDC config
/// field, query dialect). Every access reads from here. See CONTEXT.md "Lane".
struct Lane {
    source_type: &'static str,
    host_port: String,
    container: &'static str,
    /// `docker exec` SQL-shell prefix; empty for a non-SQL source (Mongo).
    client: &'static [&'static str],
    /// Extra export-YAML line(s) a CDC run needs (`slot:` / `server_id:`); `{soak_slot}` is [`soak_slot`].
    cdc_field: &'static str,
    /// `information_schema` WHERE prefix that qualifies the schema.
    schema_qual: &'static str,
    /// The source client's column separator.
    sep: char,
}

impl Lane {
    fn of(engine: Engine, mode: Mode) -> Lane {
        use Engine::*;
        use Mode::*;
        // One table. Batch and CDC targets sit in the same block per engine, so
        // the 5432-vs-5434 split-brain is impossible by construction.
        match (engine, mode) {
            (Postgres, Batch) => Lane {
                source_type: "postgres",
                host_port: stand_host_port("postgres"),
                container: stand_container("postgres"),
                client: &*PG_CLIENT,
                cdc_field: "",
                schema_qual: "",
                sep: '|',
            },
            (Postgres, Cdc) => Lane {
                source_type: "postgres",
                host_port: stand_host_port("postgres-cdc"),
                container: stand_container("postgres-cdc"),
                client: &*PG_CLIENT,
                cdc_field: "      slot: {soak_slot}\n",
                schema_qual: "",
                sep: '|',
            },
            (Mysql, Batch) => Lane {
                source_type: "mysql",
                host_port: stand_host_port("mysql"),
                container: stand_container("mysql"),
                client: &*MY_CLIENT,
                cdc_field: "",
                schema_qual: MY_SCHEMA_QUAL.as_str(),
                sep: '\t',
            },
            (Mysql, Cdc) => Lane {
                source_type: "mysql",
                host_port: stand_host_port("mysql-cdc"),
                container: stand_container("mysql-cdc"),
                client: &*MY_CLIENT,
                cdc_field: "      server_id: 47010\n",
                schema_qual: MY_SCHEMA_QUAL.as_str(),
                sep: '\t',
            },
            // Targeting is known; SQL-dialect + CDC fields fill in as these wire up.
            (Mssql, m) => Lane {
                source_type: "mssql",
                host_port: stand_host_port(if m == Cdc { "mssql-cdc" } else { "mssql" }),
                container: stand_container(if m == Cdc { "mssql-cdc" } else { "mssql" }),
                client: &[],
                cdc_field: "",
                schema_qual: "",
                sep: '|',
            },
            (Mongo, m) => Lane {
                source_type: "mongo",
                host_port: stand_host_port(if m == Cdc { "mongo-rs" } else { "mongo" }),
                container: stand_container(if m == Cdc { "mongo-rs" } else { "mongo" }),
                client: &[],
                cdc_field: "",
                schema_qual: "",
                sep: '\t',
            },
        }
    }

    /// The source connection URL for `db` on this lane (127.0.0.1 — colima
    /// forwards IPv4 only, and some drivers try `::1` first).
    fn url(&self, db: &str) -> String {
        match self.source_type {
            "postgres" => format!("postgresql://rivet:rivet@{}/{db}", self.host_port),
            "mysql" => format!("mysql://rivet:rivet@{}/{db}", self.host_port),
            "mssql" => format!("sqlserver://sa:Rivet_Passw0rd!@{}/{db}", self.host_port),
            _ => format!("mongodb://{}/{db}?directConnection=true", self.host_port),
        }
    }
}

/// The warehouse a cell loads into and re-reads for its oracles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Warehouse {
    BigQuery,
    Snowflake,
}

impl Warehouse {
    /// The `load:` block's `target:` discriminator.
    fn target(self) -> &'static str {
        match self {
            Warehouse::BigQuery => "bigquery",
            Warehouse::Snowflake => "snowflake",
        }
    }
}

/// A warehouse truth check — the loaded table re-read in full. Applies to a
/// batch export AND a CDC-loaded table (TypeFidelity matters either way). Every
/// CASE declares ≥1; the runner FAILS on a `Skipped` (no-op) outcome, so a
/// `test:` cell can't hide a no-op (the guard's re-expressed strength-floor).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WarehouseOracle {
    /// Exported row-count == source `COUNT(*)`.
    RowCount,
    /// Per-column NULL count in the warehouse == source (a "degrade to null"
    /// cell path is a silent-loss path — counts of hand-picked columns miss it).
    NullProfile,
    /// `COUNT(DISTINCT id)` in the warehouse == source (catches type-bracket /
    /// keyset drop where a self-consistent subset passes count checks).
    DistinctId,
    /// Warehouse column type family == the resolved source semantic type.
    TypeFidelity,
    /// Every value in the warehouse == the source, read by DuckDB on both sides
    /// (`dev/release_oracle/value_diff.py`, the release gate's own comparer). Batch
    /// BigQuery cells only: a CDC table holds history, not the source's current state.
    Values,
    /// After a `cleanup_source` load, the GCS staging prefix holds NO objects —
    /// the cleanup side-effect (bucket wiped), not just that the data survived
    /// it. A cleanup that silently didn't run passes the data oracles but fails
    /// this one.
    StagingWiped,
}

/// A CDC-soak truth check — a process metric over the churn, evaluated only by
/// `run_soak`. Splitting it from [`WarehouseOracle`] makes "soak oracle passed to
/// `run()`" a **compile** error instead of a runtime `Skipped`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SoakOracle {
    /// Last-quarter peak RSS ≤ 1.5× first-quarter (leak detector).
    FlatRss,
    /// DISTINCT(id) across all parts ≥ churned-id count (zero gaps).
    ZeroGap,
}

// ── Fixture (the "heavy" tier lives here) ────────────────────────────────────

#[derive(Clone)]
pub struct Fixture {
    /// The source table (`content_items`, `rivet_type_matrix`, …).
    pub table: String,
    /// Row target. Heavy-batch = 1_000_000; heavy-CDC uses a 100k base + churn.
    pub rows: usize,
}

impl Fixture {
    pub fn heavy_batch(table: &str) -> Self {
        Fixture {
            table: table.into(),
            rows: 1_000_000,
        }
    }
    pub fn heavy_cdc_base(table: &str) -> Self {
        Fixture {
            table: table.into(),
            rows: 100_000,
        }
    }
    /// A tiny fixture for a fast live smoke — validate the pipeline, not scale.
    pub fn smoke(table: &str) -> Self {
        Fixture {
            table: table.into(),
            rows: 2_000,
        }
    }
}

/// Shape of a CDC soak: how long, and how much churn per cycle. The heavy tier
/// aims at ~500k mutations over the run (the design's heavy-CDC churn budget).
pub struct SoakConfig {
    pub minutes: u64,
    pub updates_per_cycle: usize,
    pub deletes_per_cycle: usize,
}

impl SoakConfig {
    pub fn heavy() -> Self {
        SoakConfig {
            minutes: 45,
            updates_per_cycle: 200,
            deletes_per_cycle: 20,
        }
    }
    /// A minutes-long smoke of the same machinery (for the tracer).
    pub fn quick() -> Self {
        SoakConfig {
            minutes: 1,
            updates_per_cycle: 50,
            deletes_per_cycle: 5,
        }
    }
}

// ── Environment (the internal-artifact preconditions) ────────────────────────

/// Snowflake connection config (only required by Snowflake cells).
struct SfEnv {
    connection: String,
    account: String,
    user: String,
    private_key_path: String,
    role: Option<String>,
    warehouse: String,
    database: String,
    schema: String,
    storage_integration: String,
}

struct HarnessEnv {
    /// This crate's root — the `seed` binary and `dev/*/init.sql` live here.
    oss_dir: PathBuf,
    gcs_bucket: String,
    bq_project: Option<String>,
    sf: Option<SfEnv>,
}

/// The live matrix cells need a warehouse env (`RIVET_TEST_GCS_BUCKET` + creds).
/// CI sweeps `cargo test -- --ignored` WITHOUT it, so each runner soft-skips
/// there (returns no oracles → `assert_all_pass` passes) instead of panicking in
/// `HarnessEnv::load`. On a box with creds the cells run for real. Mirrors the
/// `src/load` live-test soft-skip.
fn no_live_warehouse_env() -> bool {
    std::env::var("RIVET_TEST_GCS_BUCKET").is_err()
}

impl HarnessEnv {
    fn load() -> Result<Self> {
        // The matrix now lives in the OSS crate, so the seed files + init SQL are
        // in this crate's own tree.
        let oss_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let sf = match std::env::var("RIVET_SF_CONNECTION") {
            Ok(connection) => Some(SfEnv {
                connection,
                account: std::env::var("RIVET_SNOWFLAKE_ACCOUNT")
                    .context("RIVET_SNOWFLAKE_ACCOUNT unset")?,
                user: std::env::var("RIVET_SNOWFLAKE_USER")
                    .context("RIVET_SNOWFLAKE_USER unset")?,
                private_key_path: std::env::var("RIVET_SNOWFLAKE_KEY")
                    .context("RIVET_SNOWFLAKE_KEY unset")?,
                role: std::env::var("RIVET_SNOWFLAKE_ROLE")
                    .ok()
                    .filter(|r| !r.is_empty()),
                warehouse: std::env::var("RIVET_SF_WAREHOUSE")
                    .context("RIVET_SF_WAREHOUSE unset")?,
                database: std::env::var("RIVET_SF_DATABASE").context("RIVET_SF_DATABASE unset")?,
                schema: std::env::var("RIVET_SF_SCHEMA").unwrap_or_else(|_| "PUBLIC".into()),
                storage_integration: std::env::var("RIVET_SF_STORAGE_INTEGRATION")
                    .context("RIVET_SF_STORAGE_INTEGRATION unset")?,
            }),
            Err(_) => None,
        };
        Ok(HarnessEnv {
            oss_dir,
            gcs_bucket: std::env::var("RIVET_TEST_GCS_BUCKET")
                .context("RIVET_TEST_GCS_BUCKET unset")?,
            bq_project: std::env::var("BIGQUERY_TEST_PROJECT").ok(),
            sf,
        })
    }

    fn bq_project(&self) -> Result<&str> {
        self.bq_project
            .as_deref()
            .context("BIGQUERY_TEST_PROJECT unset (required for a BigQuery cell)")
    }

    fn sf(&self) -> Result<&SfEnv> {
        self.sf
            .as_ref()
            .context("RIVET_SF_* unset (required for a Snowflake cell)")
    }
}

// ── The orchestrator ─────────────────────────────────────────────────────────

pub struct Verification {
    pub engine: Engine,
    pub mode: Mode,
    pub fixture: Fixture,
    pub warehouse: Warehouse,
    targets: Vec<Warehouse>,
    initial_snapshot: bool,
}

/// Result of one oracle evaluation. `Skipped` when the oracle is a no-op for
/// the lane — which the guard treats as a strength-floor violation, not a pass.
#[derive(Debug)]
pub enum OracleOutcome {
    Pass,
    Fail { detail: String },
    Skipped { why: String },
}

/// Why a runner reports `Skipped` rather than an empty result. `assert_all_pass`
/// panics on Skipped and walks straight through an empty vec — so an empty return
/// is a cell that verified nothing and said it passed.
const SKIP_WHY: &str = "RIVET_TEST_GCS_BUCKET unset — no live warehouse env. This cell verified NOTHING; a green run without it is absence, not success";

impl Verification {
    pub fn new(engine: Engine, mode: Mode, fixture: Fixture) -> Self {
        Verification {
            engine,
            mode,
            fixture,
            warehouse: Warehouse::BigQuery,
            targets: vec![Warehouse::BigQuery],
            initial_snapshot: false,
        }
    }

    /// Select the warehouse this cell loads into and re-reads (default BigQuery).
    pub fn warehouse(mut self, warehouse: Warehouse) -> Self {
        self.warehouse = warehouse;
        self.targets = vec![warehouse];
        self
    }

    /// Load ONE extract into each of `targets` in order and grade each (`cleanup_source` on the last only).
    pub fn warehouses(mut self, targets: &[Warehouse]) -> Self {
        self.warehouse = targets[0];
        self.targets = targets.to_vec();
        self
    }

    /// This cell aimed at one warehouse: what the per-warehouse helpers read.
    fn on(&self, warehouse: Warehouse) -> Verification {
        Verification {
            engine: self.engine,
            mode: self.mode,
            fixture: self.fixture.clone(),
            warehouse,
            targets: vec![warehouse],
            initial_snapshot: self.initial_snapshot,
        }
    }

    /// Drop `table` and its `__changes` in every target warehouse.
    fn reset_targets(&self, env: &HarnessEnv, table: &str) -> Result<()> {
        self.targets
            .iter()
            .try_for_each(|w| self.on(*w).reset_warehouse_objects(env, table))
    }

    /// Load the extract under `prefix` into every target in order (`cleanup_source` on the last
    /// only) and grade each with `grade(cell, last)`; outcome names carry the warehouse when there
    /// are several.
    fn load_into_each(
        &self,
        env: &HarnessEnv,
        work: &TempWork,
        prefix: &str,
        what: &str,
        grade: impl Fn(&Verification, bool) -> Result<Vec<(String, OracleOutcome)>>,
    ) -> Result<Vec<(String, OracleOutcome)>> {
        let mut out = Vec::new();
        for (i, w) in self.targets.iter().enumerate() {
            let cell = self.on(*w);
            let last = i + 1 == self.targets.len();
            let cfg = work.write(
                &format!("load-{}.yaml", w.target()),
                &cell.extraction_yaml(env, prefix, last)?,
            );
            run(
                rivet().args(["load", "-c"]).arg(&cfg),
                &format!("{what} into {}", w.target()),
            )?;
            if cell.keeps_snowflake_base() {
                run(
                    rivet().args(["compact", "-c"]).arg(&cfg),
                    &format!("rivet compact (cdc) into {}", w.target()),
                )?;
            }
            for (name, outcome) in grade(&cell, last)? {
                let name = if self.targets.len() > 1 {
                    format!("{}:{name}", w.target())
                } else {
                    name
                };
                out.push((name, outcome));
            }
        }
        Ok(out)
    }

    /// A Snowflake CDC stream with no baseline grades the change log and its view.
    fn keeps_log_view(&self) -> bool {
        self.warehouse == Warehouse::Snowflake && self.mode == Mode::Cdc && !self.initial_snapshot
    }

    /// A Snowflake CDC stream with a baseline keeps a base that waits for `rivet compact`.
    fn keeps_snowflake_base(&self) -> bool {
        self.warehouse == Warehouse::Snowflake && self.mode == Mode::Cdc && self.initial_snapshot
    }

    /// Turn on `cdc.initial: snapshot` — the first CDC run anchors, backfills
    /// every preexisting row, then drains. Used by [`Self::run_cdc_backfill`].
    pub fn initial_snapshot(mut self) -> Self {
        self.initial_snapshot = true;
        self
    }

    /// Run the full pipeline and evaluate each requested oracle. A CASE with an
    /// empty oracle list, or any `Skipped` outcome, is a strength-floor failure.
    pub fn run(&self, oracles: &[WarehouseOracle]) -> Result<Vec<(String, OracleOutcome)>> {
        // Order matters: an empty oracle list is a CONFIG error whatever the
        // environment, so it is answered before the env check — otherwise a machine
        // without credentials cannot tell a mis-declared cell from a skipped one.
        if oracles.is_empty() {
            bail!("strength-floor: a `test:` case must declare ≥1 oracle (ADR-0001)");
        }
        if no_live_warehouse_env() {
            // A `Skipped` per requested oracle, NOT an empty vec: `assert_all_pass`
            // panics on Skipped and walks straight through an empty list, so the
            // empty return made every cell in the matrix pass vacuously on a machine
            // with no credentials — while this function's own doc called that a
            // strength-floor failure.
            return Ok(oracles
                .iter()
                .map(|o| {
                    (
                        format!("{o:?}"),
                        OracleOutcome::Skipped {
                            why: SKIP_WHY.to_string(),
                        },
                    )
                })
                .collect());
        }
        let env = HarnessEnv::load()?;
        let work = TempWork::new("rivet-pro-matrix")?;

        self.seed(&env)?;
        let prefix = self.extract_to_gcs(&env, &work)?;
        let gcs_prefix = format!("gs://{}/{}", env.gcs_bucket, prefix);
        self.load_into_each(&env, &work, &prefix, "rivet load", |cell, last| {
            let table = cell.warehouse_table_ref(&env, &cell.loaded_table_name())?;
            // StagingWiped checks the GCS prefix after the last load; every other
            // oracle re-reads the loaded table.
            oracles
                .iter()
                .filter(|o| last || **o != WarehouseOracle::StagingWiped)
                // Values compares through BigQuery's own reader (value_diff.py).
                .filter(|o| cell.warehouse == Warehouse::BigQuery || **o != WarehouseOracle::Values)
                .map(|o| {
                    let outcome = match o {
                        WarehouseOracle::StagingWiped => Verification::staging_wiped(&gcs_prefix)?,
                        WarehouseOracle::RowCount
                        | WarehouseOracle::NullProfile
                        | WarehouseOracle::DistinctId
                        | WarehouseOracle::TypeFidelity
                        | WarehouseOracle::Values => cell.evaluate(&table, *o)?,
                    };
                    Ok((format!("{o:?}"), outcome))
                })
                .collect()
        })
    }

    /// The CDC soak runner (`SoakFlatRss` / `SoakZeroGap`). Distinct from `run()`:
    /// it churns the seeded heavy base under repeated bounded CDC runs, sampling
    /// the EXTRACTOR's peak RSS each cycle, then loads every captured part to
    /// BigQuery and checks completeness against the churned id set.
    pub fn run_soak(
        &self,
        cfg: &SoakConfig,
        warehouse: &[WarehouseOracle],
        soak: &[SoakOracle],
    ) -> Result<Vec<(String, OracleOutcome)>> {
        if no_live_warehouse_env() {
            return Ok(vec![(
                "run_soak".to_string(),
                OracleOutcome::Skipped {
                    why: SKIP_WHY.to_string(),
                },
            )]);
        }
        if self.mode != Mode::Cdc {
            bail!("run_soak requires Mode::Cdc");
        }
        if warehouse.is_empty() && soak.is_empty() {
            bail!("strength-floor: a soak `test:` case must declare ≥1 oracle (ADR-0001)");
        }
        let env = HarnessEnv::load()?;
        let work = TempWork::new("rivet-pro-soak")?;
        // Trailing slash = a real GCS "directory" (see extract_to_gcs), so the
        // manifest lands at `.../content_items/manifest.json`, not concatenated.
        let prefix = format!("soak/{}/{}/", self.engine.source_type(), self.fixture.table);
        let full_prefix = format!("gs://{}/{}", env.gcs_bucket, prefix);
        let _ = Command::new("gcloud")
            .args(["storage", "rm", "-r", &format!("{full_prefix}**")])
            .status();
        self.reset_targets(&env, &self.loaded_table_name())?;

        self.reset_cdc_anchor(&prefix);
        self.seed(&env)?; // the heavy base
        // Same filename `pro_load` reads — one config drives both extract & load.
        let cdc_cfg = work.write("extract.yaml", &self.extraction_yaml(&env, &prefix, true)?);

        // Anchor first: one CDC run BEFORE any churn pins the checkpoint at the
        // current binlog position (MySQL has no server-side anchor), so every
        // subsequent churn is captured. Without it the first cycle's churn is lost.
        Self::cdc_run_peak_rss(&cdc_cfg)?;
        let deadline = Instant::now() + Duration::from_secs(cfg.minutes * 60);
        let mut rss_mb: Vec<f64> = Vec::new();
        let mut churned: Vec<i64> = Vec::new();
        while Instant::now() < deadline {
            churned.extend(self.churn(cfg)?);
            rss_mb.push(Self::cdc_run_peak_rss(&cdc_cfg)?);
        }
        churned.sort_unstable();
        churned.dedup();
        let churned_distinct = i64::try_from(churned.len()).unwrap();

        // Warehouse oracles (TypeFidelity, null-profile, …) apply to the CDC-loaded
        // table exactly as in batch; soak oracles are process metrics over the run.
        self.load_into_each(&env, &work, &prefix, "rivet load (soak)", |cell, _| {
            let table = cell.warehouse_table_ref(&env, &cell.loaded_table_name())?;
            let mut out = Vec::new();
            for o in warehouse {
                out.push((format!("{o:?}"), cell.evaluate(&table, *o)?));
            }
            for o in soak {
                out.push((
                    format!("{o:?}"),
                    cell.eval_soak(*o, &table, &rss_mb, churned_distinct)?,
                ));
            }
            Ok(out)
        })
    }

    /// A focused Mongo CDC cell: seed two docs, capture an update + a delete, load
    /// the change log through `rivet load --cdc`, and assert the current-state
    /// view's **soft-delete** flag. Mongo has no SQL client / OSS seed, so it
    /// drives `mongosh` directly instead of the generic seed/churn machinery.
    ///
    /// Timeline: insert `_id:1,2` → anchor CDC run → update `_id:1`, delete
    /// `_id:2` → capture CDC run → load `--cdc --pk _id`. The dedup view must show
    /// `_id:1` live and `_id:2` as a tombstone (`__is_deleted = true`).
    pub fn run_mongo_cdc_delete(&self) -> Result<Vec<(String, OracleOutcome)>> {
        if no_live_warehouse_env() {
            return Ok(vec![(
                "run_mongo_cdc_delete".to_string(),
                OracleOutcome::Skipped {
                    why: SKIP_WHY.to_string(),
                },
            )]);
        }
        if self.engine != Engine::Mongo || self.mode != Mode::Cdc {
            bail!("run_mongo_cdc_delete is Mongo+Cdc only");
        }
        let env = HarnessEnv::load()?;
        let work = TempWork::new("rivet-mongo-cdc")?;
        let coll = self.fixture.table.clone();
        let db = stand_bench_db();

        // Fresh collection + two documents.
        self.mongosh(
            db,
            &format!("db.{coll}.drop(); db.{coll}.insertMany([{{_id:1,v:'a'}},{{_id:2,v:'b'}}]);"),
        )?;

        let prefix = format!("matrix/mongo/{coll}/");
        let full_prefix = format!("gs://{}/{}", env.gcs_bucket, prefix);
        let _ = Command::new("gcloud")
            .args(["storage", "rm", "-r", &format!("{full_prefix}**")])
            .status();
        self.reset_targets(&env, &self.loaded_table_name())?;
        // A fresh checkpoint so the anchor pins at the current resume token.
        let _ =
            std::fs::remove_file(std::env::temp_dir().join(format!("ckpt-matrix_mongo_{coll}_")));

        let cfg = work.write("extract.yaml", &self.extraction_yaml(&env, &prefix, true)?);
        // Anchor: one bounded CDC run BEFORE any change pins the resume token, so
        // the mutations below are captured (Mongo has no server-side anchor).
        run(rivet().args(["run", "-c"]).arg(&cfg), "rivet run (anchor)")?;
        self.mongosh(
            db,
            &format!(
                "db.{coll}.updateOne({{_id:1}},{{$set:{{v:'a2'}}}}); db.{coll}.deleteOne({{_id:2}});"
            ),
        )?;
        run(rivet().args(["run", "-c"]).arg(&cfg), "rivet run (capture)")?;

        // Load the change log + (re)build the current-state dedup view. Mode
        // (cdc) and the pk (_id) come from the config's `load:` block.
        self.load_into_each(&env, &work, &prefix, "rivet load (cdc)", |cell, _| {
            let view = cell.warehouse_table_ref(&env, &cell.loaded_table_name())?;
            let t = cell.wh_table(&view);
            let live =
                cell.wh_scalar(&format!("SELECT COUNT(*) FROM {t} WHERE NOT __is_deleted"))?;
            let tombstoned =
                cell.wh_scalar(&format!("SELECT COUNT(*) FROM {t} WHERE __is_deleted"))?;

            Ok(vec![
                // `_id:1` survives its update; `_id:2` is hidden by the live filter.
                (
                    "live_excludes_deleted".into(),
                    compare("live-count", live, 1),
                ),
                // The delete is an auditable tombstone, not a silent disappearance.
                (
                    "delete_sets_is_deleted".into(),
                    compare("tombstone-count", tombstoned, 1),
                ),
            ])
        })
    }

    /// A focused Mongo BATCH cell: seed N docs via `mongosh`, full-scan extract
    /// (`mode: full` — Mongo's ONLY non-CDC mode; incremental is a SQL-cursor
    /// concept Mongo has no analogue for), load (OVERWRITE), and assert row count
    /// / distinct `_id` / the staging wipe. Mongo has no SQL client, so it drives
    /// `mongosh` directly (the generic `run()` seed is SQL-only) and reads back
    /// via the warehouse with a bespoke oracle set (`evaluate()` assumes a SQL
    /// source + an `id` column — neither holds for Mongo's `_id`/JSON-blob model).
    pub fn run_mongo_batch(&self) -> Result<Vec<(String, OracleOutcome)>> {
        if no_live_warehouse_env() {
            return Ok(vec![(
                "run_mongo_batch".to_string(),
                OracleOutcome::Skipped {
                    why: SKIP_WHY.to_string(),
                },
            )]);
        }
        if self.engine != Engine::Mongo || self.mode != Mode::Batch {
            bail!("run_mongo_batch is Mongo+Batch only");
        }
        let env = HarnessEnv::load()?;
        let work = TempWork::new("rivet-mongo-batch")?;
        let coll = self.fixture.table.clone();
        let n = self.fixture.rows;
        let db = stand_bench_db();

        // Fresh collection with N docs (PK `_id` 1..=N).
        self.mongosh(
            db,
            &format!(
                "db.{coll}.drop(); let d = []; \
                 for (let i = 1; i <= {n}; i++) d.push({{_id: i, v: 'doc-' + i}}); \
                 db.{coll}.insertMany(d);"
            ),
        )?;

        let prefix = format!("matrix/mongo/{coll}/");
        let full_prefix = format!("gs://{}/{}", env.gcs_bucket, prefix);
        let _ = Command::new("gcloud")
            .args(["storage", "rm", "-r", &format!("{full_prefix}**")])
            .status();
        self.reset_targets(&env, &coll)?;

        // ONE config drives extract + load; the Mongo batch source_ref is a
        // `table:` (collection), not a SQL query (see extraction_yaml).
        let cfg = work.write("extract.yaml", &self.extraction_yaml(&env, &prefix, true)?);
        run(
            rivet().args(["run", "-c"]).arg(&cfg),
            "rivet run (mongo batch extract)",
        )?;
        self.load_into_each(
            &env,
            &work,
            &prefix,
            "rivet load (mongo batch)",
            |cell, last| {
                // For a Mongo batch the export's `table:` (the collection) IS the load
                // target table — plan_loads names it from the `table:` field, which wins
                // over the export name — so read back `coll`, NOT the engine-prefixed
                // `loaded_table_name()` the SQL batch path (which has no `table:`) uses.
                let table = cell.warehouse_table_ref(&env, &coll)?;
                let t = cell.wh_table(&table);
                let rows = cell.wh_scalar(&format!("SELECT COUNT(*) FROM {t}"))?;
                let distinct = cell.wh_scalar(&format!("SELECT COUNT(DISTINCT _id) FROM {t}"))?;
                let n = i64::try_from(n).unwrap();
                let mut out: Vec<(String, OracleOutcome)> = vec![
                    // The full scan lands every seeded doc, exactly once.
                    ("RowCount".into(), compare("row-count", rows, n)),
                    ("DistinctId".into(), compare("distinct-_id", distinct, n)),
                ];
                if last {
                    out.push(
                        // cleanup_source wiped the staging prefix after the verified load.
                        (
                            "StagingWiped".into(),
                            Verification::staging_wiped(&full_prefix)?,
                        ),
                    );
                }
                Ok(out)
            },
        )
    }

    /// A focused CDC **backfill** cell: turn CDC on for a PRE-EXISTING table via
    /// `cdc.initial: snapshot`, apply live changes, load, and assert the
    /// current-state view keeps the whole backfill.
    ///
    /// Pins the snapshot/stream seam: `initial: snapshot` rows load from a plain
    /// full-snapshot parquet (NULL `__op`/`__pos` in `__changes`), so the view
    /// must read them as live (`COALESCE(__op='delete',FALSE)`) and rank them
    /// oldest — else `WHERE NOT __is_deleted` silently drops the entire backfill.
    ///
    /// Timeline: seed N rows → anchor+snapshot+drain → insert 1 / update 1 /
    /// delete 1 → drain → load `--cdc --pk id`. Live must equal N (N−1 delete +1
    /// insert), tombstoned 1, and an untouched mid-backfill row live.
    pub fn run_cdc_backfill(&self) -> Result<Vec<(String, OracleOutcome)>> {
        if no_live_warehouse_env() {
            return Ok(vec![(
                "run_cdc_backfill".to_string(),
                OracleOutcome::Skipped {
                    why: SKIP_WHY.to_string(),
                },
            )]);
        }
        if self.mode != Mode::Cdc || !self.initial_snapshot {
            bail!("run_cdc_backfill needs Mode::Cdc + .initial_snapshot()");
        }
        // The dedup PK: SQL sources key on `id`, Mongo on `_id`. MSSQL's CDC lane
        // is not wired in the harness (empty `Lane` client), so it has no cell.
        let pk = match self.engine {
            Engine::Postgres | Engine::Mysql => "id",
            Engine::Mongo => "_id",
            Engine::Mssql => {
                bail!("run_cdc_backfill: MSSQL CDC is not wired in the harness (empty Lane client)")
            }
        };
        let env = HarnessEnv::load()?;
        let work = TempWork::new("rivet-cdc-backfill")?;
        let t = self.fixture.table.clone();
        let n = i64::try_from(self.fixture.rows).unwrap();

        // The preexisting data that predates CDC being turned on.
        self.seed_backfill(&t, n)?;

        let prefix = format!("matrix/{}/{}/", self.engine.source_type(), t);
        let full_prefix = format!("gs://{}/{}", env.gcs_bucket, prefix);
        let _ = Command::new("gcloud")
            .args(["storage", "rm", "-r", &format!("{full_prefix}**")])
            .status();
        self.reset_targets(&env, &self.loaded_table_name())?;
        self.reset_cdc_anchor(&prefix);

        let cfg = work.write("extract.yaml", &self.extraction_yaml(&env, &prefix, true)?);
        // Anchor → full snapshot of the N preexisting rows → drain (initial: snapshot).
        run(
            rivet().args(["run", "-c"]).arg(&cfg),
            "rivet run (snapshot)",
        )?;
        // Live changes AFTER the backfill: one insert, one update, one delete.
        self.churn_backfill(&t, n)?;
        run(rivet().args(["run", "-c"]).arg(&cfg), "rivet run (drain)")?;
        self.load_into_each(&env, &work, &prefix, "rivet load (cdc)", |cell, last| {
            let view = cell.warehouse_table_ref(&env, &cell.loaded_table_name())?;
            let vt = cell.wh_table(&view);
            let live =
                cell.wh_scalar(&format!("SELECT COUNT(*) FROM {vt} WHERE NOT __is_deleted"))?;
            let tombstoned =
                cell.wh_scalar(&format!("SELECT COUNT(*) FROM {vt} WHERE __is_deleted"))?;
            // A middle backfill row the stream never touched — the class the bug hid.
            let mid = n / 2;
            // Mongo serialises `_id` to a STRING in the warehouse (SQL sources keep a
            // numeric `id`), so the mid-row literal must be quoted for Mongo or the
            // `_id = <int>` comparison is a type error.
            let mid_lit = if cell.engine == Engine::Mongo {
                format!("'{mid}'")
            } else {
                mid.to_string()
            };
            let mid_live = cell.wh_scalar(&format!(
                "SELECT COUNT(*) FROM {vt} WHERE {pk} = {mid_lit} AND NOT __is_deleted"
            ))?;

            let mut out: Vec<(String, OracleOutcome)> = vec![
                // N preexisting − 1 delete + 1 insert = N live rows: the backfill survives.
                ("backfill_all_live".into(), compare("live-count", live, n)),
                // The delete is an auditable tombstone, not a silent disappearance.
                (
                    "delete_sets_is_deleted".into(),
                    compare("tombstone-count", tombstoned, 1),
                ),
                // The regression guard: an untouched snapshot row must read as live
                // (NULL `__op` → `COALESCE(.., FALSE)`), not vanish from the live filter.
                (
                    "untouched_backfill_row_live".into(),
                    compare("mid-row-live", mid_live, 1),
                ),
            ];
            if last {
                out.push(
                    // The cleanup side-effect: `cleanup_source: true` wiped the staging.
                    (
                        "staging_wiped".into(),
                        Verification::staging_wiped(&full_prefix)?,
                    ),
                );
            }
            Ok(out)
        })
    }

    /// A focused live INCREMENTAL cell (MySQL batch source — no binlog): a
    /// cursor-based delta load into `<t>__changes` + a cursor-ordered
    /// current-state view, with `cleanup_source`. Proves the incremental
    /// contract end to end — no-loss, cursor dedup, never-tombstones, and the
    /// staging wiped — the matrix's incremental leg.
    ///
    /// Timeline: seed N rows at `ver = 1` → run + load (first pull = all N) →
    /// update `id=1` to `v='CHANGED', ver=2` and insert `id=N+1, ver=2` → run +
    /// load (the delta). The view must show **N+1** live rows, `id=1` at the
    /// ver-2 value (the cursor-ordered dedup), zero tombstones, and an empty
    /// bucket.
    pub fn run_incremental(&self) -> Result<Vec<(String, OracleOutcome)>> {
        if no_live_warehouse_env() {
            return Ok(vec![(
                "run_incremental".to_string(),
                OracleOutcome::Skipped {
                    why: SKIP_WHY.to_string(),
                },
            )]);
        }
        let env = HarnessEnv::load()?;
        let work = TempWork::new("rivet-incremental")?;
        let t = self.fixture.table.clone();
        let n = i64::try_from(self.fixture.rows).unwrap();

        // Seed N rows at ver=1 (the preexisting data; `ver` is the cursor).
        self.source_raw(&format!(
            "DROP TABLE IF EXISTS {t}; \
             CREATE TABLE {t} (id INT PRIMARY KEY, v VARCHAR(16), ver INT NOT NULL); \
             SET SESSION cte_max_recursion_depth = {depth}; \
             INSERT INTO {t} (id, v, ver) WITH RECURSIVE seq(n) AS \
             (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < {n}) \
             SELECT n, CONCAT('r', n), 1 FROM seq;",
            depth = n + 1,
        ))?;

        let prefix = format!("matrix/incremental/{t}/");
        let full_prefix = format!("gs://{}/{}", env.gcs_bucket, prefix);
        let _ = Command::new("gcloud")
            .args(["storage", "rm", "-r", &format!("{full_prefix}**")])
            .status();
        self.reset_warehouse_objects(&env, &t)?;

        // One config drives both extract (incremental) and load. The state DB is
        // fresh (TempWork), so run 1 has no cursor and pulls all N rows.
        let cfg = work.write(
            "extract.yaml",
            &format!(
                "source:\n  type: mysql\n  url: \"{url}\"\n\
                 exports:\n  - name: {t}\n    query: \"SELECT id, v, ver FROM {t}\"\n    \
                 mode: incremental\n    cursor_column: ver\n    format: parquet\n    \
                 destination:\n      type: gcs\n      bucket: {bucket}\n      prefix: {prefix}\n\
                 load:\n  target: bigquery\n  project: {project}\n  dataset: {dataset}\n  \
                 pk: [id]\n  cleanup_source: true\n",
                url = self.lane().url(stand_bench_db()),
                bucket = env.gcs_bucket,
                project = env.bq_project()?,
                dataset = stand_bq_e2e(),
            ),
        );
        run(
            rivet().args(["run", "-c"]).arg(&cfg),
            "rivet run (incremental 1)",
        )?;
        run(
            rivet().args(["load", "-c"]).arg(&cfg),
            "rivet load (incremental 1)",
        )?;
        // Delta: bump id=1's cursor (update), add a new row above the watermark.
        self.source_raw(&format!(
            "UPDATE {t} SET v='CHANGED', ver=2 WHERE id=1; \
             INSERT INTO {t} (id, v, ver) VALUES ({}, 'new', 2);",
            n + 1
        ))?;
        run(
            rivet().args(["run", "-c"]).arg(&cfg),
            "rivet run (incremental 2)",
        )?;
        run(
            rivet().args(["load", "-c"]).arg(&cfg),
            "rivet load (incremental 2)",
        )?;

        let view = self.warehouse_table_ref(&env, &t)?;
        let vt = self.wh_table(&view);
        let live = self.wh_scalar(&format!("SELECT COUNT(*) FROM {vt} WHERE NOT __is_deleted"))?;
        let tombstoned =
            self.wh_scalar(&format!("SELECT COUNT(*) FROM {vt} WHERE __is_deleted"))?;
        let id1_changed = self.wh_scalar(&format!(
            "SELECT COUNT(*) FROM {vt} WHERE id = 1 AND v = 'CHANGED'"
        ))?;

        Ok(vec![
            // N seeded − 0 delete + 1 insert = N+1 live rows (no delta lost).
            (
                "incremental_current_state".into(),
                compare("live-count", live, n + 1),
            ),
            // id=1's ver-2 update won over ver-1 via the cursor-ordered view.
            (
                "cursor_dedup".into(),
                compare("id1-ver2-won", id1_changed, 1),
            ),
            // Incremental can't observe deletes — the view never tombstones.
            (
                "never_tombstones".into(),
                compare("tombstone-count", tombstoned, 0),
            ),
            // The cleanup side-effect: `cleanup_source: true` wiped the staging.
            ("staging_wiped".into(), Self::staging_wiped(&full_prefix)?),
        ])
    }

    /// Seed `n` preexisting rows/docs (PK `1..=n`) — the data `initial: snapshot`
    /// backfills. SQL sources go through the `id` seed client; Mongo has no SQL
    /// client so it seeds `_id` documents via `mongosh`.
    fn seed_backfill(&self, table: &str, n: i64) -> Result<()> {
        match self.engine {
            Engine::Postgres | Engine::Mysql => self.seed_backfill_table(table, n),
            Engine::Mongo => self.mongosh(
                stand_bench_db(),
                &format!(
                    "db.{table}.drop(); let d = []; \
                     for (let i = 1; i <= {n}; i++) d.push({{_id: i, v: 'orig-' + i}}); \
                     db.{table}.insertMany(d);"
                ),
            ),
            Engine::Mssql => bail!("seed_backfill: MSSQL not wired in the harness"),
        }
    }

    /// The post-backfill churn — insert PK `n+1`, update PK `1`, delete PK `2` —
    /// the live changes the drain captures on top of the snapshot.
    fn churn_backfill(&self, table: &str, n: i64) -> Result<()> {
        match self.engine {
            Engine::Postgres | Engine::Mysql => {
                self.source_raw(&format!(
                    "INSERT INTO {table} (id, v) VALUES ({}, 'brand-new')",
                    n + 1
                ))?;
                self.source_raw(&format!(
                    "UPDATE {table} SET v = 'changed-after-snapshot' WHERE id = 1"
                ))?;
                self.source_raw(&format!("DELETE FROM {table} WHERE id = 2"))?;
                Ok(())
            }
            Engine::Mongo => self.mongosh(
                stand_bench_db(),
                &format!(
                    "db.{table}.insertOne({{_id: {}, v: 'brand-new'}}); \
                     db.{table}.updateOne({{_id: 1}}, {{$set: {{v: 'changed-after-snapshot'}}}}); \
                     db.{table}.deleteOne({{_id: 2}});",
                    n + 1
                ),
            ),
            Engine::Mssql => bail!("churn_backfill: MSSQL not wired in the harness"),
        }
    }

    /// Drop + recreate the cell's table and seed `n` rows (`id` 1..=n) on a SQL
    /// source — the preexisting data `cdc.initial: snapshot` backfills.
    fn seed_backfill_table(&self, table: &str, n: i64) -> Result<()> {
        let sql = match self.engine {
            Engine::Mysql => format!(
                "DROP TABLE IF EXISTS {table}; \
                 CREATE TABLE {table} (id INT PRIMARY KEY, v VARCHAR(48)); \
                 SET SESSION cte_max_recursion_depth = {depth}; \
                 INSERT INTO {table} (id, v) WITH RECURSIVE seq(n) AS \
                 (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < {n}) \
                 SELECT n, CONCAT('orig-', n) FROM seq;",
                depth = n + 1,
            ),
            Engine::Postgres => format!(
                "DROP TABLE IF EXISTS {table}; \
                 CREATE TABLE {table} (id INT PRIMARY KEY, v VARCHAR(48)); \
                 INSERT INTO {table} (id, v) \
                 SELECT g, 'orig-' || g FROM generate_series(1, {n}) g;"
            ),
            Engine::Mssql | Engine::Mongo => bail!("seed_backfill_table: unsupported engine"),
        };
        self.source_raw(&sql)?;
        Ok(())
    }

    /// Run a `mongosh` snippet against the lane's Mongo container.
    fn mongosh(&self, db: &str, js: &str) -> Result<()> {
        let lane = self.lane();
        run(
            Command::new("docker").args([
                "exec",
                lane.container,
                "mongosh",
                db,
                "--quiet",
                "--eval",
                js,
            ]),
            "mongosh",
        )
    }

    /// One churn cycle on the SOURCE: heavy UPDATEs (they stream heavy before/after
    /// images — the memory stressor) + DELETEs, returning the touched ids. Fresh
    /// heavy INSERTs are the documented next step (need per-column row generation).
    fn churn(&self, cfg: &SoakConfig) -> Result<Vec<i64>> {
        match self.engine {
            Engine::Postgres => {
                let t = &self.fixture.table;
                let upd = self.source_raw(&format!(
                    "UPDATE {t} SET updated_at = now() \
                     WHERE id IN (SELECT id FROM {t} ORDER BY id LIMIT {}) RETURNING id",
                    cfg.updates_per_cycle
                ))?;
                let del = self.source_raw(&format!(
                    "DELETE FROM {t} \
                     WHERE id IN (SELECT id FROM {t} ORDER BY id DESC LIMIT {}) RETURNING id",
                    cfg.deletes_per_cycle
                ))?;
                Ok(upd
                    .lines()
                    .chain(del.lines())
                    .filter_map(|l| l.trim().parse::<i64>().ok())
                    .collect())
            }
            Engine::Mysql => {
                let t = &self.fixture.table;
                // MySQL has no RETURNING and forbids an UPDATE/DELETE whose subquery
                // hits the same table (error 1093) — so capture the ids first, then
                // mutate by IN-list.
                let ids = |sql: &str| -> Result<Vec<i64>> {
                    Ok(self
                        .source_raw(sql)?
                        .lines()
                        .filter_map(|l| l.trim().parse().ok())
                        .collect())
                };
                let in_list =
                    |v: &[i64]| v.iter().map(i64::to_string).collect::<Vec<_>>().join(",");

                let upd = ids(&format!(
                    "SELECT id FROM {t} ORDER BY id LIMIT {}",
                    cfg.updates_per_cycle
                ))?;
                if !upd.is_empty() {
                    self.source_raw(&format!(
                        "UPDATE {t} SET updated_at = NOW() WHERE id IN ({})",
                        in_list(&upd)
                    ))?;
                }
                let del = ids(&format!(
                    "SELECT id FROM {t} ORDER BY id DESC LIMIT {}",
                    cfg.deletes_per_cycle
                ))?;
                if !del.is_empty() {
                    self.source_raw(&format!("DELETE FROM {t} WHERE id IN ({})", in_list(&del)))?;
                }
                Ok(upd.into_iter().chain(del).collect())
            }
            other @ (Engine::Mssql | Engine::Mongo) => {
                bail!("churn not wired for {other:?} — encode as a `gap`")
            }
        }
    }

    /// One bounded CDC extract, returning its peak RSS in MiB. `/usr/bin/time -l`
    /// (macOS) reports "maximum resident set size" in bytes on stderr.
    fn cdc_run_peak_rss(cdc_cfg: &Path) -> Result<f64> {
        let out = Command::new("/usr/bin/time")
            .arg("-l")
            .arg(rivet().get_program())
            .args(["run", "-c"])
            .arg(cdc_cfg)
            .output()
            .context("spawn timed rivet run")?;
        if !out.status.success() {
            bail!(
                "cdc cycle exited {}: {}",
                out.status,
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        let bytes = stderr
            .lines()
            .find(|l| l.contains("maximum resident set size"))
            .and_then(|l| l.split_whitespace().next())
            .and_then(|n| n.parse::<f64>().ok())
            .context("parse peak RSS from `/usr/bin/time -l`")?;
        Ok(bytes / 1_048_576.0)
    }

    fn eval_soak(
        &self,
        oracle: SoakOracle,
        bq_table: &str,
        rss_mb: &[f64],
        churned_distinct: i64,
    ) -> Result<OracleOutcome> {
        match oracle {
            // Leak detector: last-quarter peak ≤ 1.5× first-quarter peak.
            SoakOracle::FlatRss => {
                if rss_mb.len() < 4 {
                    return Ok(OracleOutcome::Skipped {
                        why: "soak too short for an RSS trend (<4 cycles)".into(),
                    });
                }
                let q = rss_mb.len() / 4;
                let peak = |s: &[f64]| s.iter().copied().fold(0.0_f64, f64::max);
                let first = peak(&rss_mb[..q]);
                let last = peak(&rss_mb[rss_mb.len() - q..]);
                Ok(if last <= 1.5 * first {
                    OracleOutcome::Pass
                } else {
                    OracleOutcome::Fail {
                        detail: format!(
                            "RSS grew: last-quarter {last:.0}MB > 1.5× first-quarter {first:.0}MB (leak)"
                        ),
                    }
                })
            }
            // Completeness: every churned id is present in the warehouse.
            SoakOracle::ZeroGap => {
                let captured = self.wh_scalar(&format!(
                    "SELECT COUNT(DISTINCT id) FROM {}",
                    self.wh_table(bq_table)
                ))?;
                Ok(if captured >= churned_distinct {
                    OracleOutcome::Pass
                } else {
                    OracleOutcome::Fail {
                        detail: format!(
                            "gap: warehouse has {captured} distinct ids < {churned_distinct} churned"
                        ),
                    }
                })
            }
        }
    }

    // ── stage 1: seed the fixture (native seeds/fixture file, applied by dev.pytools.seed_fixture) ──────────
    /// Forget the CDC position a prior cell left for `prefix` (the checkpoint file,
    /// and on Postgres the replication slot that is its server-side twin), so a
    /// re-seeded fixture anchors fresh instead of resuming into the seed's TRUNCATE.
    fn reset_cdc_anchor(&self, prefix: &str) {
        let _ = std::fs::remove_file(
            std::env::temp_dir().join(format!("ckpt-{}", prefix.replace('/', "_"))),
        );
        if self.engine == Engine::Postgres {
            let _ = self.source_raw(&format!(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
                 WHERE slot_name = '{}'",
                soak_slot()
            ));
        }
    }

    fn seed(&self, env: &HarnessEnv) -> Result<()> {
        if self.engine == Engine::Mongo {
            bail!(
                "engine {:?} has no native fixture seed yet — encode as a `gap`",
                self.engine
            );
        }
        let lane = self.lane();
        run(
            Command::new("uv")
                .current_dir(&env.oss_dir)
                .args(["run", "python", "-m", "dev.pytools.seed_fixture", "--yes"])
                .args([
                    "--url",
                    &lane.url(stand_bench_db()),
                    "--container",
                    lane.container,
                ])
                .args(["--content-items", &self.fixture.rows.to_string()])
                .args([
                    "--users",
                    "0",
                    "--orders-per-user",
                    "0",
                    "--events-per-user",
                    "0",
                ])
                .args([
                    "--page-views",
                    "0",
                    "--coalesce-rows",
                    "0",
                    "--sparse-rows",
                    "0",
                ]),
            "seed",
        )
    }

    // ── stage 2: OSS extract → GCS parquet ───────────────────────────────────
    /// Extract the cell's table under `matrix/<engine>/<table>/`; that relative prefix.
    fn extract_to_gcs(&self, env: &HarnessEnv, work: &TempWork) -> Result<String> {
        // Trailing slash makes this a real "directory": rivet's GCS `prefix` is a
        // literal string prepended to each file, so `.../content_items` (no slash)
        // yields `content_items<file>` and every run's parquet shares one string
        // prefix — the load then reads them all. `.../content_items/` isolates a run.
        let prefix = format!(
            "matrix/{}/{}/",
            self.engine.source_type(),
            self.fixture.table
        );
        let full_prefix = format!("gs://{}/{}", env.gcs_bucket, prefix);
        // Clear any prior run's parquet so `load` doesn't accumulate stale rows.
        let _ = Command::new("gcloud")
            .args(["storage", "rm", "-r", &format!("{full_prefix}**")])
            .status();
        self.reset_targets(env, &self.loaded_table_name())?;
        let cfg = work.write("extract.yaml", &self.extraction_yaml(env, &prefix, true)?);
        run(
            rivet().args(["run", "-c"]).arg(&cfg),
            "rivet run (extract → gcs)",
        )?;
        Ok(prefix)
    }

    /// The unqualified name `rivet load` gives the target: the engine-qualified
    /// export `name` for batch, the bare source `table` for CDC.
    fn loaded_table_name(&self) -> String {
        match self.mode {
            Mode::Batch => format!("{}_{}", self.engine.source_type(), self.fixture.table),
            Mode::Cdc => self.fixture.table.clone(),
        }
    }

    /// The fully-qualified id of the loaded table for the cell's warehouse —
    /// what the oracle re-reads. BigQuery: `project.dataset.table`; Snowflake:
    /// `database.schema.table`.
    fn warehouse_table_ref(&self, env: &HarnessEnv, table: &str) -> Result<String> {
        Ok(match self.warehouse {
            Warehouse::BigQuery => format!("{}.{}.{table}", env.bq_project()?, stand_bq_e2e()),
            Warehouse::Snowflake => {
                let sf = env.sf()?;
                format!("{}.{}.{}", sf.database, sf.schema, table)
            }
        })
    }

    /// Drop the cell's warehouse objects an earlier run left — the view, the table and its
    /// change log — so a load with a fresh state DB never meets a table it did not create.
    fn reset_warehouse_objects(&self, env: &HarnessEnv, table: &str) -> Result<()> {
        let changes = format!("{table}__changes");
        let objects = match self.warehouse {
            Warehouse::BigQuery => bq_rows(&format!(
                "SELECT table_name, table_type FROM `{}.{}`.INFORMATION_SCHEMA.TABLES \
                 WHERE table_name IN ('{table}', '{changes}')",
                env.bq_project()?,
                stand_bq_e2e()
            ))?,
            Warehouse::Snowflake => {
                let sf = env.sf()?;
                sf_rows(
                    &Self::sf_conn()?,
                    &format!(
                        "SELECT TABLE_NAME, TABLE_TYPE FROM {}.INFORMATION_SCHEMA.TABLES \
                         WHERE TABLE_SCHEMA = UPPER('{}') \
                         AND TABLE_NAME IN (UPPER('{table}'), UPPER('{changes}'))",
                        sf.database, sf.schema
                    ),
                )?
            }
        };
        for (name, kind) in objects {
            let verb = if kind.to_uppercase().contains("VIEW") {
                "DROP VIEW"
            } else {
                "DROP TABLE"
            };
            let fq = self.wh_table(&self.warehouse_table_ref(env, &name)?);
            let sql = format!("{verb} {fq}");
            match self.warehouse {
                Warehouse::BigQuery => run(
                    Command::new("bq").args(["query", "--nouse_legacy_sql", "--format=none", &sql]),
                    "bq drop (reset_warehouse_objects)",
                )?,
                Warehouse::Snowflake => {
                    snow_json(&Self::sf_conn()?, &sql)?;
                }
            }
        }
        Ok(())
    }

    /// The cleanup side-effect: after a `cleanup_source: true` load, the GCS
    /// staging prefix must hold no objects. `gcloud storage ls` prints the keys
    /// to stdout when any exist, and prints nothing (exiting non-zero, "matched
    /// no objects" on stderr) when the prefix is empty — so an empty stdout is
    /// the PASS case, non-empty is FAIL with the leftover keys.
    fn staging_wiped(gcs_prefix: &str) -> Result<OracleOutcome> {
        let out = Command::new("gcloud")
            .args(["storage", "ls", &format!("{gcs_prefix}**")])
            .output()
            .context("gcloud storage ls (staging_wiped)")?;
        let stdout = String::from_utf8_lossy(&out.stdout);
        let keys: Vec<&str> = stdout
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        if keys.is_empty() {
            Ok(OracleOutcome::Pass)
        } else {
            Ok(OracleOutcome::Fail {
                detail: format!(
                    "cleanup_source did not wipe the staging: {} object(s) remain under {gcs_prefix} (e.g. {})",
                    keys.len(),
                    keys.first().copied().unwrap_or("")
                ),
            })
        }
    }

    // ── stage 4: oracle — re-read the warehouse, compare to source ───────────
    fn evaluate(&self, wh_table: &str, oracle: WarehouseOracle) -> Result<OracleOutcome> {
        let t = self.wh_table(wh_table);
        match oracle {
            WarehouseOracle::RowCount => Ok(compare(
                "row-count",
                self.wh_scalar(&format!("SELECT COUNT(*) FROM {t}"))?,
                self.source_scalar(&format!("SELECT COUNT(*) FROM {}", self.fixture.table))?,
            )),
            WarehouseOracle::DistinctId => Ok(compare(
                "distinct-id",
                self.wh_scalar(&format!("SELECT COUNT(DISTINCT id) FROM {t}"))?,
                self.source_scalar(&format!(
                    "SELECT COUNT(DISTINCT id) FROM {}",
                    self.fixture.table
                ))?,
            )),
            WarehouseOracle::NullProfile => {
                let cols = self.source_columns()?;
                if cols.is_empty() {
                    return Ok(OracleOutcome::Skipped {
                        why: "source has no columns".into(),
                    });
                }
                let dest =
                    null_counts(&cols, |c| self.wh_col(c), &t, |sql, n| self.wh_ints(sql, n))?;
                let src = null_counts(&cols, str::to_string, &self.fixture.table, |sql, n| {
                    self.source_ints(sql, n)
                })?;
                Ok(null_profile_verdict(&cols, &dest, &src))
            }
            // Warehouse column type FAMILY == the source's semantic type family.
            // This is the loaders' headline: it catches jsonb→STRING, timestamptz→
            // DATETIME, numeric→FLOAT64 drift that row/null checks sail past. Both
            // sides read from INFORMATION_SCHEMA (SQL, no JSON parsing).
            WarehouseOracle::TypeFidelity => {
                let src = self.source_column_types()?;
                let dst = self.wh_column_types(wh_table)?;
                for (name, sfam) in &src {
                    match dst.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)) {
                        None => {
                            return Ok(OracleOutcome::Fail {
                                detail: format!(
                                    "type-fidelity[{name}]: column absent in warehouse"
                                ),
                            });
                        }
                        Some((_, dfam)) if dfam != sfam => {
                            return Ok(OracleOutcome::Fail {
                                detail: format!(
                                    "type-fidelity[{name}]: warehouse {dfam} != source {sfam}"
                                ),
                            });
                        }
                        _ => {}
                    }
                }
                Ok(OracleOutcome::Pass)
            }
            WarehouseOracle::Values => self.values_match_source(wh_table),
            // StagingWiped inspects the GCS prefix, not the warehouse table, so the
            // runner dispatches it to `staging_wiped(&gcs_prefix)` directly (it holds
            // the prefix; `evaluate` does not). Reaching here means a runner forgot
            // that branch — bail loudly rather than silently pass.
            WarehouseOracle::StagingWiped => {
                bail!("StagingWiped must be dispatched via staging_wiped(), not evaluate()")
            }
        }
    }

    /// Values of the loaded table against the source, through the gate's DuckDB comparer.
    fn values_match_source(&self, wh_table: &str) -> Result<OracleOutcome> {
        if self.warehouse != Warehouse::BigQuery || self.mode != Mode::Batch {
            bail!(
                "Values is a batch BigQuery oracle; declared on {:?} {:?}",
                self.warehouse,
                self.mode
            );
        }
        let [project, dataset, table] = wh_table.split('.').collect::<Vec<_>>()[..] else {
            bail!("Values: `{wh_table}` is not project.dataset.table");
        };
        let out = capture(
            Command::new("uv")
                .current_dir(env!("CARGO_MANIFEST_DIR"))
                .env("BQ_ORACLE_PROJECT", project)
                .env("BQ_ORACLE_DATASET", dataset)
                .args([
                    "run",
                    "python",
                    "-m",
                    "dev.release_oracle.value_diff",
                    "bigquery",
                ])
                .args([
                    self.engine.source_type(),
                    &self.url(stand_bench_db()),
                    dataset,
                ])
                .args([self.fixture.table.as_str(), table]),
            "value_diff bigquery",
        )?;
        let v: serde_json::Value = serde_json::from_str(out.lines().last().unwrap_or_default())
            .with_context(|| format!("value_diff printed no JSON: {out}"))?;
        let diffs = v["diffs"].as_array().cloned().unwrap_or_default();
        Ok(match (v["rows"].as_i64(), diffs.is_empty()) {
            (Some(0) | None, _) => OracleOutcome::Fail {
                detail: format!("values: the warehouse read back no rows: {v}"),
            },
            (_, true) => OracleOutcome::Pass,
            (_, false) => OracleOutcome::Fail {
                detail: format!("values differ from the source: {diffs:?}"),
            },
        })
    }

    /// This verification's resolved [`Lane`] — the single home for targeting.
    fn lane(&self) -> Lane {
        Lane::of(self.engine, self.mode)
    }

    /// The source connection URL (mode-aware via the lane).
    fn url(&self, db: &str) -> String {
        self.lane().url(db)
    }

    /// The `docker exec` prefix for the SOURCE (container + SQL shell), from the
    /// lane; bails for a non-SQL source (Mongo has an empty client).
    fn source_client(&self) -> Result<(&'static str, Vec<&'static str>)> {
        let lane = self.lane();
        if lane.client.is_empty() {
            bail!("SQL source client not wired for {:?}", self.engine);
        }
        Ok((lane.container, lane.client.to_vec()))
    }

    /// Raw stdout of a SOURCE query.
    fn source_raw(&self, sql: &str) -> Result<String> {
        let (container, shell) = self.source_client()?;
        let mut cmd = Command::new("docker");
        cmd.args(["exec", container]).args(&shell).arg(sql);
        capture(&mut cmd, "source query")
    }

    /// The one row of a SOURCE query as `n` integers, split on the lane's column separator.
    fn source_ints(&self, sql: &str, n: usize) -> Result<Vec<i64>> {
        let out = self.source_raw(sql)?;
        parse_int_row("source", &single_line(&out, "source")?, self.lane().sep, n)
    }

    /// A single scalar from the SOURCE.
    fn source_scalar(&self, sql: &str) -> Result<i64> {
        Ok(self.source_ints(sql, 1)?[0])
    }

    /// The fixture table's columns, in ordinal order (drives NullProfile).
    fn source_columns(&self) -> Result<Vec<String>> {
        let schema_filter = self.lane().schema_qual;
        let sql = format!(
            "SELECT column_name FROM information_schema.columns \
             WHERE {schema_filter}table_name='{}' ORDER BY ordinal_position",
            self.fixture.table
        );
        Ok(self
            .source_raw(&sql)?
            .lines()
            .map(|l| l.trim().to_string())
            .filter(|l| !l.is_empty())
            .collect())
    }

    /// `(column, semantic-type-family)` for the SOURCE, in ordinal order.
    fn source_column_types(&self) -> Result<Vec<(String, String)>> {
        let lane = self.lane();
        if lane.client.is_empty() {
            bail!("column types not wired for {:?}", self.engine);
        }
        let (schema_filter, sep) = (lane.schema_qual, lane.sep);
        let sql = format!(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE {schema_filter}table_name='{}' ORDER BY ordinal_position",
            self.fixture.table
        );
        Ok(self
            .source_raw(&sql)?
            .lines()
            .filter_map(|l| l.trim().split_once(sep))
            .map(|(n, t)| (n.trim().to_string(), family_src(self.engine, t.trim())))
            .collect())
    }

    /// `(column, type-family)` for the loaded table, via the warehouse's
    /// `INFORMATION_SCHEMA`.
    fn wh_column_types(&self, wh_table: &str) -> Result<Vec<(String, String)>> {
        match self.warehouse {
            Warehouse::BigQuery => {
                // `project.dataset.table` → `project.dataset.INFORMATION_SCHEMA.COLUMNS`.
                let (proj_ds, table) = wh_table.rsplit_once('.').context("bq table id")?;
                let sql = format!(
                    "SELECT column_name, data_type FROM `{proj_ds}.INFORMATION_SCHEMA.COLUMNS` \
                     WHERE table_name = '{table}'"
                );
                Ok(bq_rows(&sql)?
                    .into_iter()
                    .map(|(n, t)| (n, family_bq(&t)))
                    .collect())
            }
            Warehouse::Snowflake => {
                // `db.schema.table`; INFORMATION_SCHEMA is per-database and stores
                // unquoted identifiers upper-cased.
                let parts: Vec<&str> = wh_table.split('.').collect();
                let [db, schema, table] = parts.as_slice() else {
                    bail!("snowflake table id must be db.schema.table: {wh_table}");
                };
                // Snowflake folds every integer AND decimal into `NUMBER`; split
                // them back by scale (scale 0 = integer) so the family matches the
                // source's int/decimal distinction instead of failing every int.
                let sql = format!(
                    "SELECT column_name, \
                     CASE WHEN data_type = 'NUMBER' AND numeric_scale = 0 THEN 'INT' \
                          ELSE data_type END \
                     FROM {db}.INFORMATION_SCHEMA.COLUMNS \
                     WHERE table_schema = UPPER('{schema}') AND table_name = UPPER('{table}')"
                );
                Ok(sf_rows(&Self::sf_conn()?, &sql)?
                    .into_iter()
                    .map(|(n, t)| (n, family_sf(&t)))
                    .collect())
            }
        }
    }

    /// The warehouse-quoted table id for a re-read query (BigQuery back-ticks the
    /// path; Snowflake leaves it bare so the unquoted upper-cased object resolves).
    fn wh_table(&self, t: &str) -> String {
        match self.warehouse {
            Warehouse::BigQuery => format!("`{t}`"),
            Warehouse::Snowflake => t.to_string(),
        }
    }

    /// A column reference for a re-read query (BigQuery back-tick; Snowflake bare).
    fn wh_col(&self, c: &str) -> String {
        match self.warehouse {
            Warehouse::BigQuery => format!("`{c}`"),
            Warehouse::Snowflake => c.to_string(),
        }
    }

    /// The one row of a warehouse query as `n` integers.
    fn wh_ints(&self, sql: &str, n: usize) -> Result<Vec<i64>> {
        match self.warehouse {
            Warehouse::BigQuery => bq_ints(sql, n),
            Warehouse::Snowflake => sf_ints(&Self::sf_conn()?, sql, n),
        }
    }

    /// A single scalar re-read from the cell's warehouse.
    fn wh_scalar(&self, sql: &str) -> Result<i64> {
        Ok(self.wh_ints(sql, 1)?[0])
    }

    /// The `snow` connection name for a Snowflake cell.
    fn sf_conn() -> Result<String> {
        std::env::var("RIVET_SF_CONNECTION").context("RIVET_SF_CONNECTION unset (Snowflake cell)")
    }

    // ── config generators (hand-written YAML — no serde dep) ─────────────────
    fn extraction_yaml(&self, env: &HarnessEnv, gcs_prefix: &str, cleanup: bool) -> Result<String> {
        let lane = self.lane();
        // The `load:` block — per-warehouse target config, declared once.
        let load_block = match self.warehouse {
            Warehouse::BigQuery => format!(
                "load:\n  target: bigquery\n  project: {project}\n  dataset: {dataset}\n  cleanup_source: {cleanup}\n",
                project = env.bq_project()?,
                dataset = stand_bq_e2e(),
            ),
            Warehouse::Snowflake => {
                let sf = env.sf()?;
                format!(
                    "load:\n  target: snowflake\n  account: {account}\n  user: {user}\n  \
                     private_key_path: {key}\n{role}  warehouse: {wh}\n  \
                     database: {db}\n  schema: {sc}\n  storage_integration: {si}\n  \
                     cleanup_source: {cleanup}\n",
                    account = sf.account,
                    user = sf.user,
                    key = sf.private_key_path,
                    role = sf
                        .role
                        .as_ref()
                        .map(|r| format!("  role: {r}\n"))
                        .unwrap_or_default(),
                    wh = sf.warehouse,
                    db = sf.database,
                    sc = sf.schema,
                    si = sf.storage_integration,
                )
            }
        };
        // CDC/incremental loads carry the dedup view's PK in the `load:` block —
        // the CLI no longer takes `--pk`. SQL sources key on `id`, Mongo on `_id`.
        let load_block = if self.mode == Mode::Cdc {
            let pk = if self.engine == Engine::Mongo {
                "_id"
            } else {
                "id"
            };
            // A Snowflake stream names a baseline (`initial: snapshot`) to keep a base; one without
            // grades the change log and its current-state view.
            let layout = if self.keeps_log_view() {
                "  layout: log_view\n"
            } else {
                ""
            };
            format!("{load_block}  pk: [{pk}]\n{layout}")
        } else {
            load_block
        };
        let (mode, cdc_fields) = match self.mode {
            Mode::Batch => ("full", String::new()),
            Mode::Cdc => {
                // A per-fixture checkpoint so a bounded run resumes where the last
                // left off (the anchor-at-open discipline the OSS Rig follows).
                let ckpt =
                    std::env::temp_dir().join(format!("ckpt-{}", gcs_prefix.replace('/', "_")));
                // `initial: snapshot` backfills preexisting rows before draining.
                let initial = if self.initial_snapshot {
                    "      initial: snapshot\n"
                } else {
                    ""
                };
                (
                    "cdc",
                    format!(
                        "    cdc:\n      until_current: true\n      checkpoint: {}\n{}{}",
                        ckpt.display(),
                        initial,
                        lane.cdc_field.replace("{soak_slot}", &soak_slot())
                    ),
                )
            }
        };
        // The export NAME becomes the loaded BigQuery table name — qualify it by
        // engine so `mysql`/`pg` runs don't collide, and so the oracle (which
        // queries `{engine}_{table}`) reads exactly what `load` created.
        let name = format!("{}_{}", lane.source_type, self.fixture.table);
        // CDC captures a TABLE (via binlog/slot); a SQL batch runs a query; Mongo
        // has no SQL, so a Mongo batch names the collection via `table:` too
        // (`mode: full` is Mongo's only non-CDC mode).
        let source_ref = match (self.mode, self.engine) {
            (Mode::Batch, Engine::Mongo) => format!("table: {}", self.fixture.table),
            (Mode::Batch, _) => format!("query: \"SELECT * FROM {}\"", self.fixture.table),
            (Mode::Cdc, _) => format!("table: {}", self.fixture.table),
        };
        // ONE config: source + exports + destination + a top-level `load:` block.
        // `rivet run` ignores `load:` (extract); `rivet load` reads it (load).
        Ok(format!(
            "source:\n  type: {ty}\n  url: \"{url}\"\nexports:\n  - name: {name}\n    \
             {source_ref}\n    mode: {mode}\n{cdc_fields}    format: parquet\n    \
             destination:\n      type: gcs\n      bucket: {bucket}\n      prefix: {prefix}\n\
             {load_block}",
            ty = lane.source_type,
            url = lane.url(stand_bench_db()),
            mode = mode,
            cdc_fields = cdc_fields,
            bucket = env.gcs_bucket,
            prefix = gcs_prefix,
        ))
    }
}

// ── shell-out helpers ────────────────────────────────────────────────────────

fn run(cmd: &mut Command, what: &str) -> Result<()> {
    let status = cmd.status().with_context(|| format!("spawn {what}"))?;
    if !status.success() {
        bail!("{what} exited {status}");
    }
    Ok(())
}

fn capture(cmd: &mut Command, what: &str) -> Result<String> {
    let out = cmd.output().with_context(|| format!("spawn {what}"))?;
    if !out.status.success() {
        bail!(
            "{what} exited {}: stderr=[{}] stdout=[{}]",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim(),
            String::from_utf8_lossy(&out.stdout).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Columns per null-count query: keeps a wide table's statement far under every engine's length limit.
const NULL_PROFILE_COLUMNS_PER_QUERY: usize = 100;

/// The only non-empty line of `text`; anything else is an error.
fn single_line(text: &str, what: &str) -> Result<String> {
    let mut lines = text.lines().map(str::trim).filter(|l| !l.is_empty());
    let line = lines
        .next()
        .with_context(|| format!("{what}: no data row"))?;
    ensure!(lines.next().is_none(), "{what}: more than one data row");
    Ok(line.to_string())
}

/// `line` split on `sep` as exactly `n` integers.
fn parse_int_row(what: &str, line: &str, sep: char, n: usize) -> Result<Vec<i64>> {
    let vals = line
        .split(sep)
        .map(|x| x.trim().parse::<i64>())
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parse {what} integers from `{line}`"))?;
    ensure!(
        vals.len() == n,
        "{what}: {} values, expected {n}",
        vals.len()
    );
    Ok(vals)
}

/// `SELECT COUNT(*) - COUNT(c), ... FROM table` for `cols`, each referenced through `col`.
fn null_count_select(cols: &[String], col: &impl Fn(&str) -> String, table: &str) -> String {
    let items: Vec<String> = cols
        .iter()
        .map(|c| format!("COUNT(*) - COUNT({})", col(c)))
        .collect();
    format!("SELECT {} FROM {table}", items.join(", "))
}

/// Per-column NULL counts of `table`, one query per [`NULL_PROFILE_COLUMNS_PER_QUERY`] columns run by `run`.
fn null_counts(
    cols: &[String],
    col: impl Fn(&str) -> String,
    table: &str,
    mut run: impl FnMut(&str, usize) -> Result<Vec<i64>>,
) -> Result<Vec<i64>> {
    let mut out = Vec::with_capacity(cols.len());
    for chunk in cols.chunks(NULL_PROFILE_COLUMNS_PER_QUERY) {
        let got = run(&null_count_select(chunk, &col, table), chunk.len())?;
        ensure!(
            got.len() == chunk.len(),
            "null-profile: {} counts for {} columns",
            got.len(),
            chunk.len()
        );
        out.extend(got);
    }
    Ok(out)
}

/// Pass iff every column's warehouse NULL count equals the source's; a failure names the first column that differs.
fn null_profile_verdict(cols: &[String], dest: &[i64], src: &[i64]) -> OracleOutcome {
    if dest.len() != cols.len() || src.len() != cols.len() {
        return OracleOutcome::Fail {
            detail: format!(
                "null-profile: {} columns, warehouse {} counts, source {} counts",
                cols.len(),
                dest.len(),
                src.len()
            ),
        };
    }
    match cols
        .iter()
        .zip(dest.iter().zip(src))
        .find(|(_, (d, s))| d != s)
    {
        Some((c, (d, s))) => OracleOutcome::Fail {
            detail: format!("null-profile[{c}]: warehouse {d} nulls != source {s}"),
        },
        None => OracleOutcome::Pass,
    }
}

/// Pass iff the warehouse re-read equals the source; the oracle's verdict.
fn compare(what: &str, dest: i64, src: i64) -> OracleOutcome {
    if dest == src {
        OracleOutcome::Pass
    } else {
        OracleOutcome::Fail {
            detail: format!("{what}: warehouse {dest} != source {src}"),
        }
    }
}

/// `bq query` returning one row of `n` integers (CSV, header-stripped).
fn bq_ints(sql: &str, n: usize) -> Result<Vec<i64>> {
    let out = capture(
        Command::new("bq").args(["query", "--nouse_legacy_sql", "--format=csv", sql]),
        "bq query",
    )?;
    let body = out.split_once('\n').map_or("", |(_, rest)| rest);
    parse_int_row("bq", &single_line(body, "bq")?, ',', n)
}

/// `bq query` returning `(col0, col1)` rows (CSV, header-stripped).
fn bq_rows(sql: &str) -> Result<Vec<(String, String)>> {
    let out = capture(
        Command::new("bq").args(["query", "--nouse_legacy_sql", "--format=csv", sql]),
        "bq query",
    )?;
    Ok(out
        .lines()
        .skip(1)
        .filter_map(|l| l.split_once(','))
        .map(|(a, b)| (a.trim().to_string(), b.trim().to_string()))
        .collect())
}

/// Source `data_type` → the fidelity-critical semantic family. First cut: the
/// distinctions that actually drift (json/tstz/decimal); unknown types fall back
/// to the raw string so a mismatch surfaces rather than hiding.
fn family_src(engine: Engine, data_type: &str) -> String {
    let t = data_type.to_ascii_lowercase();
    let fam = match engine {
        Engine::Postgres => match t.as_str() {
            "jsonb" | "json" => "json",
            "timestamp with time zone" => "ts_tz",
            "timestamp without time zone" => "ts_notz",
            "date" => "date",
            "numeric" => "decimal",
            "double precision" | "real" => "float",
            "smallint" | "integer" | "bigint" => "int",
            "boolean" => "bool",
            "text" | "character varying" | "character" => "text",
            "bytea" => "bytes",
            "uuid" => "uuid",
            _ => return t,
        },
        Engine::Mysql => match t.as_str() {
            "json" => "json",
            "datetime" => "ts_notz",
            "timestamp" => "ts_tz",
            "date" => "date",
            "decimal" => "decimal",
            "double" | "float" => "float",
            "tinyint" | "smallint" | "mediumint" | "int" | "bigint" => "int",
            "varchar" | "char" | "text" | "tinytext" | "mediumtext" | "longtext" => "text",
            "binary" | "varbinary" | "blob" | "tinyblob" | "mediumblob" | "longblob" => "bytes",
            _ => return t,
        },
        Engine::Mssql | Engine::Mongo => return t,
    };
    fam.to_string()
}

/// BigQuery `data_type` → the same semantic family space as [`family_src`].
fn family_bq(data_type: &str) -> String {
    let fam = match data_type.to_ascii_uppercase().as_str() {
        "JSON" => "json",
        "TIMESTAMP" => "ts_tz",
        "DATETIME" => "ts_notz",
        "DATE" => "date",
        "NUMERIC" | "BIGNUMERIC" => "decimal",
        "FLOAT64" => "float",
        "INT64" => "int",
        "BOOL" => "bool",
        "STRING" => "text",
        "BYTES" => "bytes",
        other => return other.to_lowercase(),
    };
    fam.to_string()
}

/// `snow sql --format json`, returning the parsed JSON array. `snow` echoes the
/// statement before the result, so slice from the first `[`.
fn snow_json(conn: &str, sql: &str) -> Result<serde_json::Value> {
    let mut cmd = Command::new("snow");
    cmd.args(["sql", "-c", conn, "--format", "json", "-q", sql]);
    // The loader reads the key path from this env; mirror it so the oracle uses
    // the same connection identity.
    if let Ok(key) = std::env::var("RIVET_SNOWFLAKE_KEY") {
        cmd.env(
            format!(
                "SNOWFLAKE_CONNECTIONS_{}_PRIVATE_KEY_PATH",
                conn.to_uppercase()
            ),
            key,
        );
    }
    let out = capture(&mut cmd, "snow sql")?;
    let start = out.find('[').context("snow: no JSON array in output")?;
    serde_json::from_str(&out[start..]).with_context(|| format!("parse snow json from: {out}"))
}

/// Rows of `sql`, read through DuckDB's `snowflake` extension: a second client, so the loader's own transport never grades itself.
fn sf_read(conn: &str, sql: &str) -> Result<Vec<Vec<serde_json::Value>>> {
    let var = |k: &str| std::env::var(k).with_context(|| format!("{k} unset"));
    sf_reader::snowflake_rows(
        conn,
        &var("RIVET_SF_DATABASE")?,
        &var("RIVET_SF_WAREHOUSE")?,
        sql,
    )
    .map_err(Failed)
}

/// The one row of `sql` as `n` integers.
fn sf_ints(conn: &str, sql: &str, n: usize) -> Result<Vec<i64>> {
    let rows = sf_read(conn, sql)?;
    let [row] = rows.as_slice() else {
        bail!("snowflake: {} rows, expected 1", rows.len());
    };
    ensure!(
        row.len() == n,
        "snowflake: {} values, expected {n}",
        row.len()
    );
    row.iter()
        .map(|val| match val {
            serde_json::Value::Number(x) => x.as_i64().context("snowflake: value not an i64"),
            serde_json::Value::String(x) => x.trim().parse().context("snowflake: parse string"),
            other @ (serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Array(_)
            | serde_json::Value::Object(_)) => bail!("snowflake: unexpected value {other}"),
        })
        .collect()
}

/// `(col0, col1)` of every row, in SELECT order.
fn sf_rows(conn: &str, sql: &str) -> Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    for row in sf_read(conn, sql)? {
        let [a, b, ..] = row.as_slice() else {
            bail!("snowflake: a row of fewer than two columns: {row:?}")
        };
        out.push((json_str(a), json_str(b)));
    }
    Ok(out)
}

fn json_str(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        other @ (serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::Array(_)
        | serde_json::Value::Object(_)) => other.to_string(),
    }
}

/// Snowflake `data_type` → the same semantic family space as [`family_bq`].
fn family_sf(data_type: &str) -> String {
    // Snowflake normalizes types: NUMBER(p,s), TIMESTAMP_TZ(9), VARCHAR(n), …
    // Take the head token before any `(` and map the family.
    let head = data_type
        .split('(')
        .next()
        .unwrap_or(data_type)
        .trim()
        .to_ascii_uppercase();
    let fam = match head.as_str() {
        "VARIANT" | "OBJECT" => "json",
        "TIMESTAMP_TZ" | "TIMESTAMP_LTZ" => "ts_tz",
        "TIMESTAMP_NTZ" | "DATETIME" => "ts_notz",
        "DATE" => "date",
        "INT" => "int",
        "NUMBER" | "DECIMAL" | "NUMERIC" => "decimal",
        "FLOAT" | "DOUBLE" | "REAL" => "float",
        "BOOLEAN" => "bool",
        "TEXT" | "VARCHAR" | "STRING" | "CHAR" => "text",
        "BINARY" | "VARBINARY" => "bytes",
        other => return other.to_lowercase(),
    };
    fam.to_string()
}

/// A self-cleaning tempdir for generated configs.
struct TempWork {
    dir: PathBuf,
}

impl TempWork {
    fn new(tag: &str) -> Result<Self> {
        let dir = std::env::temp_dir().join(format!("{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        Ok(TempWork { dir })
    }
    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let p = self.path(name);
        std::fs::write(&p, contents).expect("write temp config");
        p
    }
}

impl Drop for TempWork {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[cfg(test)]
mod generated_configs {
    use crate::harness::{Engine, Fixture, HarnessEnv, Mode, SfEnv, Verification, Warehouse};
    use std::path::PathBuf;

    fn offline_env() -> HarnessEnv {
        HarnessEnv {
            oss_dir: PathBuf::from("."),
            gcs_bucket: "bucket".into(),
            bq_project: Some("project".into()),
            sf: Some(SfEnv {
                connection: "conn".into(),
                account: "org-acct".into(),
                user: "USR".into(),
                private_key_path: "/key.p8".into(),
                role: None,
                warehouse: "WH".into(),
                database: "DB".into(),
                schema: "SC".into(),
                storage_integration: "INT".into(),
            }),
        }
    }

    #[test]
    fn every_config_a_cell_generates_loads_without_a_refusal() {
        let env = offline_env();
        for engine in rivet::config::SourceType::ALL
            .into_iter()
            .filter_map(Engine::of)
        {
            for (mode, snapshot) in [(Mode::Batch, false), (Mode::Cdc, false), (Mode::Cdc, true)] {
                for warehouse in [Warehouse::BigQuery, Warehouse::Snowflake] {
                    let mut cell =
                        Verification::new(engine, mode, Fixture::smoke("t")).warehouse(warehouse);
                    if snapshot {
                        cell = cell.initial_snapshot();
                    }
                    let yaml = cell.extraction_yaml(&env, "p/", true).expect("a config");
                    if let Err(e) = rivet::config::Config::from_yaml(&yaml) {
                        panic!(
                            "{engine:?} {mode:?} snapshot={snapshot} {warehouse:?}: {e}\n{yaml}"
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod null_profile {
    use crate::harness::{
        NULL_PROFILE_COLUMNS_PER_QUERY, OracleOutcome, null_count_select, null_counts,
        null_profile_verdict, parse_int_row, single_line,
    };

    fn names(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("c{i}")).collect()
    }

    #[test]
    fn the_select_counts_every_column_through_the_warehouse_quoting() {
        let cols = vec!["Order".to_string(), "id".to_string()];
        let sql = null_count_select(&cols, &|c| format!("`{c}`"), "`p.d.t`");
        assert_eq!(
            sql,
            "SELECT COUNT(*) - COUNT(`Order`), COUNT(*) - COUNT(`id`) FROM `p.d.t`"
        );
    }

    #[test]
    fn a_wide_table_is_read_in_chunks_and_keeps_column_order() {
        let cols = names(2 * NULL_PROFILE_COLUMNS_PER_QUERY + 50);
        let mut sizes = Vec::new();
        let got = null_counts(&cols, str::to_string, "t", |sql, n| {
            sizes.push(n);
            assert_eq!(sql.matches("COUNT(*) - COUNT(").count(), n);
            let first: i64 = sql["SELECT COUNT(*) - COUNT(c".len()..]
                .split(')')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            Ok((first..first + i64::try_from(n).unwrap()).collect())
        })
        .unwrap();
        let want = [
            NULL_PROFILE_COLUMNS_PER_QUERY,
            NULL_PROFILE_COLUMNS_PER_QUERY,
            50,
        ];
        assert_eq!(sizes, want);
        assert_eq!(
            got,
            (0..i64::try_from(cols.len()).unwrap()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_reader_that_returns_the_wrong_number_of_counts_is_an_error() {
        let err = null_counts(&names(3), str::to_string, "t", |_, _| Ok(vec![0, 0])).unwrap_err();
        assert!(err.to_string().contains("2 counts for 3 columns"), "{err}");
    }

    #[test]
    fn one_wrong_column_count_fails_naming_that_column() {
        let cols = names(20);
        let src = vec![0i64; 20];
        for i in 0..cols.len() {
            let mut dest = src.clone();
            dest[i] = 7;
            match null_profile_verdict(&cols, &dest, &src) {
                OracleOutcome::Fail { detail } => {
                    assert_eq!(
                        detail,
                        format!("null-profile[c{i}]: warehouse 7 nulls != source 0")
                    );
                }
                other @ (OracleOutcome::Pass | OracleOutcome::Skipped { .. }) => {
                    panic!("expected a Fail naming c{i}, got {other:?}")
                }
            }
        }
        assert!(matches!(
            null_profile_verdict(&cols, &src, &src),
            OracleOutcome::Pass
        ));
    }

    #[test]
    fn a_count_vector_of_the_wrong_length_never_passes() {
        let cols = names(3);
        assert!(matches!(
            null_profile_verdict(&cols, &[0, 0], &[0, 0, 0]),
            OracleOutcome::Fail { .. }
        ));
        assert!(matches!(
            null_profile_verdict(&cols, &[0, 0, 0], &[0, 0, 0, 0]),
            OracleOutcome::Fail { .. }
        ));
    }

    #[test]
    fn a_row_reader_refuses_a_shape_it_does_not_understand() {
        assert_eq!(parse_int_row("t", "1|2|3", '|', 3).unwrap(), vec![1, 2, 3]);
        assert!(parse_int_row("t", "1|2", '|', 3).is_err());
        assert!(parse_int_row("t", "1|x|3", '|', 3).is_err());
        assert!(parse_int_row("t", "1|2|3|4", '|', 3).is_err());
        assert!(single_line("", "t").is_err());
        assert!(single_line("1\n2\n", "t").is_err());
        assert_eq!(single_line("\n 4 \n", "t").unwrap(), "4");
    }
}
