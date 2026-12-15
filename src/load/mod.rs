//! Warehouse load layer — the `TargetLoader` seam, its per-warehouse adapters, and the warehouse-neutral load driver.

use crate::destination::gcs::GcsStore;
use crate::types::target::{TargetColumnSpec, TargetStatus};
use anyhow::{Context, Result};
use staging::{Cleanup, maybe_cleanup};
use std::sync::Arc;

mod bigquery;
pub(crate) mod bq_rest;
pub mod cdc;
mod clickhouse;
pub mod compact;
pub(crate) mod ledger;
pub mod orchestrate;
pub(crate) mod part_lists;
pub(crate) mod part_pos;
pub(crate) mod partition_budget;
mod pin;
pub mod plan;
pub(crate) mod pool;
pub mod reconcile;
pub mod result;
mod snowflake;
pub(crate) mod snowflake_rest;
mod staging;
pub(crate) mod target_range;

pub use crate::plan::load_settings::LoadMode;
pub use bigquery::BigQueryLoader;
pub use snowflake::SnowflakeLoader;

/// Outcome of a successful batch load.
#[derive(Debug, Clone)]
pub struct LoadReport {
    pub rows_loaded: u64,
    pub target_table: String,
    /// True when the source GCS objects were deleted after a verified load.
    pub source_cleaned: bool,
}

/// Outcome of a CDC change-log load: rows appended to the `<table>__changes` log plus the current-state dedup view rebuilt over it.
#[derive(Debug, Clone)]
pub struct CompactReport {
    pub base: String,
    /// Rows the buffer held before the merge.
    pub changes_rows: u64,
    /// MERGE statements run (one per partition window).
    pub merge_jobs: usize,
    /// Whether a buffer existed to compact at all.
    pub had_buffer: bool,
}

impl CompactReport {
    /// Adds a recovered leftover's merged rows and jobs; a recovery that ran counts as a buffer.
    pub fn with_recovered(mut self, rows: u64, jobs: usize) -> Self {
        self.changes_rows += rows;
        self.merge_jobs += jobs;
        self.had_buffer |= jobs > 0;
        self
    }
}

#[derive(Debug, Clone)]
pub struct CdcLoadReport {
    pub rows_appended: u64,
    pub changes_table: String,
    /// The table consumers read, named by the driver that built it.
    pub target: String,
    pub target_kind: ChangelogTarget,
    /// Whether `cleanup_source` wiped the staged Parquet after this load.
    pub source_cleaned: bool,
    /// The baseline leg this load landed in the base (base-and-buffer layout), before the buffer append.
    pub baseline: Option<LoadReport>,
}

/// What `CdcLoadReport::target` is: the dedup view of the changelog + view layout, or the physical base of the base-and-buffer layout (compacted from the buffer).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangelogTarget {
    View,
    Base,
}

/// What a name currently is in the warehouse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectKind {
    Absent,
    Table,
    View,
    Other,
}

impl ObjectKind {
    /// Decode an adapter probe's `1·table + 2·view + 4·other` code.
    pub(crate) fn from_probe(code: u64) -> Result<Self> {
        Ok(match code {
            0 => ObjectKind::Absent,
            1 => ObjectKind::Table,
            2 => ObjectKind::View,
            4 => ObjectKind::Other,
            n => crate::rivet_bail!(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "object-kind probe returned {n}, expected 0, 1, 2 or 4"
            ),
        })
    }
}

/// A warehouse **adapter** — the small, warehouse-specific seam the [driver](run_load) drives.
pub trait TargetLoader {
    /// Fully-qualify `table` for this warehouse (`project.dataset.t` / `db.schema.t`).
    fn fqtn(&self, table: &str) -> String;

    /// Overwrite `table` with the Parquet at `uris`, materializing the native column types in `specs`.
    fn materialize(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        expected_rows: Option<u64>,
    ) -> Result<u64>;

    /// Append the CDC change Parquet into `<table>__changes` (created if absent), prepending the `__op` / `__pos` / `__seq` meta columns to `specs`.
    fn append_changelog(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        pk: &[String],
    ) -> Result<u64>;

    /// Merge `<table>__changes` (the base-and-buffer layout's per-cycle buffer) into the base `table` and drop the buffer.
    fn compact(
        &self,
        table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
        _order: cdc::CompactOrder,
    ) -> Result<CompactReport> {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "`rivet compact` reached `{}`, which {:?} never compacts",
            self.fqtn(table),
            self.warehouse()
        )
    }

    /// Buffer a tombstone into `<table>__changes` for every live row of the base `table` whose key the buffer does not hold, after a re-baseline joined the buffer.
    fn flag_absent_from_buffer(
        &self,
        table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
    ) -> Result<u64> {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "a base-and-buffer re-baseline reached `{}`, which {:?} never compacts",
            self.fqtn(table),
            self.warehouse()
        )
    }

    /// The warehouse this adapter targets — lets the shared driver build the current-state view SQL (dialect keyword + identifier quoting) in ONE place per mode instead of once per adapter.
    fn warehouse(&self) -> cdc::Warehouse;

    /// Run a `CREATE OR REPLACE VIEW` statement its way (e.g.
    fn create_view(&self, table: &str, view_sql: &str) -> Result<()>;

    /// Build the current-state view `<table>` over `<table>__changes`.
    fn create_current_view(
        &self,
        table: &str,
        pk: &[&str],
        order: &cdc::CompactOrder,
    ) -> Result<()> {
        let view = self.fqtn(table);
        let changes = self.fqtn(&format!("{table}__changes"));
        let sql = match order {
            cdc::CompactOrder::Cdc(engine) => {
                cdc::dedup_view_sql(self.warehouse(), &view, &changes, pk, *engine)
            }
            cdc::CompactOrder::Cursor(column) => {
                cdc::inc_dedup_view_sql(self.warehouse(), &view, &changes, pk, column)
            }
        };
        self.create_view(table, &sql)
    }

    /// Does `<table>__changes` already hold REAL change rows (`__pos IS NOT NULL`)?
    fn changes_has_prior_changes(&self, table: &str) -> Result<bool>;

    /// What `table` currently is: absent, a table, a view, or another object.
    fn object_kind(&self, table: &str) -> Result<ObjectKind>;

    /// `(columns in table, how many of them are among names)`, compared case-insensitively.
    fn column_overlap(&self, table: &str, names: &[&str]) -> Result<(u64, u64)>;

    /// Row count of `table`.
    fn row_count(&self, table: &str) -> Result<u64>;

    /// Rename `table` to `<table>__changes` and add `__op` / `__pos` / `__seq` (NULL on every existing row), keeping its rows, partitioning and clustering.
    fn adopt_as_changelog(&self, table: &str) -> Result<()>;

    /// The warehouse's shape control, when it has one.
    fn shape(&self) -> Option<&dyn ShapeControl> {
        None
    }
}

/// Reading and changing the shape of the tables a load writes (ADR-0034 D5).
pub trait ShapeControl {
    /// How the existing `table` differs from what this load would create (partitioning, clustering), or `None` when it matches.
    fn table_shape_conflict(&self, table: &str) -> Result<Option<String>>;

    /// How `<table>__changes` differs from what the load DECLARES, or `None` when it matches, is absent, or nothing is declared.
    fn changelog_drift(&self, table: &str) -> Result<Option<ChangelogDrift>>;

    /// The same question of the whole-table `<table>` an append is about to ADOPT as its change log.
    fn adoption_drift(&self, table: &str) -> Result<Option<ChangelogDrift>>;

    /// Re-cluster `<table>__changes` in place to the load's `cluster_by`.
    fn recluster_changelog(&self, table: &str) -> Result<()>;

    /// Rebuild `<table>__changes` with the load's partition — a billed copy of every row — and swap it in.
    fn rebuild_changelog(&self, table: &str) -> Result<()>;

    /// Objects an interrupted rebuild of `<table>__changes` left behind.
    fn rebuild_leftovers(&self, table: &str) -> Result<Vec<String>>;
}

/// The one line a load prints when its warehouse cannot verify a table's shape.
fn shape_unverified_note(warehouse: cdc::Warehouse, fqtn: &str) -> String {
    if warehouse == cdc::Warehouse::ClickHouse {
        return format!(
            "  note: `{fqtn}` — ClickHouse re-creates a whole-table load in the declared shape and \
             refuses a change log whose declared partition differs; `cluster_by` is not compared \
             with an existing change log"
        );
    }
    format!(
        "  note: `{fqtn}` — {} has no shape control here, so its partitioning and clustering \
         are not compared with the config",
        warehouse.label()
    )
}

/// How an existing change log differs from what the load declares (ADR-0034 D5).
#[derive(Debug, Clone, PartialEq)]
pub enum ChangelogDrift {
    /// A different partition: only a rebuild (a billed copy of `bytes`) can change it.
    Partition {
        existing: String,
        declared: String,
        bytes: Option<u64>,
    },
    /// A different clustering: applied to the table's metadata in place.
    Cluster {
        existing: Vec<String>,
        declared: Vec<String>,
    },
}

/// Bring `<table>__changes` to the shape the load declares.
fn settle_changelog_shape(loader: &dyn TargetLoader, table: &str, rebuild: bool) -> Result<()> {
    let changes = loader.fqtn(&format!("{table}__changes"));
    let Some(shape) = loader.shape() else {
        eprintln!("{}", shape_unverified_note(loader.warehouse(), &changes));
        return Ok(());
    };
    match before_write(shape.changelog_drift(table))? {
        None => Ok(()),
        Some(ChangelogDrift::Cluster { existing, declared }) => {
            shape.recluster_changelog(table)?;
            eprintln!(
                "  note: `{changes}` now clusters on {}, was {} — new rows land clustered and \
                 the warehouse re-clusters the rest in the background",
                column_list(&declared),
                column_list(&existing)
            );
            Ok(())
        }
        Some(ChangelogDrift::Partition {
            existing,
            declared,
            bytes,
        }) => {
            if !rebuild {
                return Err(refused(
                    crate::error::codes::LOAD_CHANGELOG_PARTITION_CHANGED,
                    rebuild_refusal(&changes, &existing, &declared, bytes),
                ));
            }
            shape.rebuild_changelog(table)?;
            eprintln!("  note: `{changes}` rebuilt: partitioned by {declared}, was {existing}");
            Ok(())
        }
    }
}

/// Why adopting a whole-table load with a different partition is refused before the rename.
fn adoption_refusal(
    table: &str,
    changes: &str,
    existing: &str,
    declared: &str,
    bytes: Option<u64>,
) -> String {
    let reads = bytes.map_or_else(
        || "every row".to_string(),
        |b| format!("every row ({})", crate::config::resolve::format_bytes(b)),
    );
    format!(
        "`{table}` (an earlier whole-table load) is partitioned by {existing}, the append declares \
         {declared}; adopting it as `{changes}` cannot re-partition it in place. `rivet load \
         --rebuild-changelog` adopts it and rebuilds the log with a billed query reading {reads} \
         — nothing was changed"
    )
}

/// Why a changed partition of the change log is refused: the rebuild, and what it reads.
fn rebuild_refusal(changes: &str, existing: &str, declared: &str, bytes: Option<u64>) -> String {
    let reads = bytes.map_or_else(
        || "every row".to_string(),
        |b| format!("every row ({})", crate::config::resolve::format_bytes(b)),
    );
    format!(
        "`{changes}` is partitioned by {existing}, the load declares {declared}; a table cannot \
         be re-partitioned in place. `rivet load --rebuild-changelog` rebuilds it with a billed \
         query reading {reads} and swaps it in — nothing was changed"
    )
}

/// Why a load stops at the remains of an interrupted rebuild.
fn leftovers_refusal(changes: &str, leftovers: &[String]) -> String {
    format!(
        "a rebuild of `{changes}` was interrupted and left {}: keep the one holding every row \
         under the name `{changes}`, drop the other, then re-run",
        leftovers
            .iter()
            .map(|l| format!("`{l}`"))
            .collect::<Vec<_>>()
            .join(" and ")
    )
}

/// `` `a`, `b` `` or `nothing`.
pub(crate) fn column_list(cols: &[String]) -> String {
    if cols.is_empty() {
        return "nothing".to_string();
    }
    cols.iter()
        .map(|c| format!("`{c}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub use crate::error::{JobWaitTimeout, Refused};

/// Mark whatever went wrong before any warehouse write as a stop, not a failure.
pub(crate) fn before_write<T>(r: Result<T>) -> Result<T> {
    r.map_err(|e| {
        if e.is::<Refused>() {
            e
        } else {
            anyhow::Error::new(Refused(e))
        }
    })
}

/// The refusal for a base name that is a VIEW.
pub(crate) fn view_as_base_refusal(base_fqtn: &str, buffer_fqtn: &str) -> String {
    format!(
        "that name is a VIEW — the current-state view of the changelog+view layout, which has no \
         base to land rows in or merge into (`{base_fqtn}`, change log `{buffer_fqtn}`). To move \
         to base+buffer, drop the view and `{buffer_fqtn}` and load again; to stay on the view, \
         set `load.layout: log_view` (or delete a written `layout:` key — a written one WINS over \
         `cdc.backfill:`, and `rivet init` writes it), and remove `cdc.backfill:` from the export \
         if it has one"
    )
}

/// Stop a load of a base-and-buffer table whose base name is a view, before any write.
pub(crate) fn refuse_view_as_base(
    loader: &dyn TargetLoader,
    table: &str,
    base_and_buffer: bool,
) -> Result<()> {
    before_write(view_as_base_check(loader, table, base_and_buffer))
}

fn view_as_base_check(loader: &dyn TargetLoader, table: &str, base_and_buffer: bool) -> Result<()> {
    if seeded!("load-view-as-base-guard-removed", true, false)
        || !base_and_buffer
        || loader.object_kind(table)? != ObjectKind::View
    {
        return Ok(());
    }
    let (base, buffer) = (
        loader.fqtn(table),
        loader.fqtn(&format!("{table}__changes")),
    );
    crate::rivet_bail!(
        crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
        "refusing to load `{base}`: {}",
        view_as_base_refusal(&base, &buffer)
    )
}

/// Stop a whole-table pass over a base whose buffer still holds rows from before it.
pub(crate) fn refuse_stale_buffer(
    loader: &dyn TargetLoader,
    table: &str,
    base_and_buffer: bool,
) -> Result<()> {
    seeded!(
        "load-append-writes-before-asking",
        stale_buffer_check(loader, table, base_and_buffer),
        before_write(stale_buffer_check(loader, table, base_and_buffer))
    )
}

/// The probes and the wording of [`refuse_stale_buffer`].
fn stale_buffer_check(loader: &dyn TargetLoader, table: &str, base_and_buffer: bool) -> Result<()> {
    if !base_and_buffer {
        return Ok(());
    }
    let changes = format!("{table}__changes");
    if loader.object_kind(&changes)? != ObjectKind::Table {
        return Ok(());
    }
    let rows = loader.row_count(&changes)?;
    if rows == 0 {
        return Ok(());
    }
    let (base, buffer) = (loader.fqtn(table), loader.fqtn(&changes));
    crate::rivet_bail!(
        crate::error::codes::LOAD_BUFFER_NOT_COMPACTED,
        "refusing to land a whole-table pass of `{base}`: `{buffer}` still holds {rows} change \
         row(s) from BEFORE it, and the next `rivet compact` would merge those older values \
         over the new base. If they belong to the CURRENT base, run `rivet compact` first; if \
         this pass re-baselines past them, drop `{buffer}`. Then re-run this `rivet load` — \
         nothing was consumed"
    )
}

/// A stop before any warehouse write, with its code and reason.
pub(crate) fn refused(code: crate::error::Code, reason: String) -> anyhow::Error {
    anyhow::Error::new(Refused(crate::error::coded(code, reason)))
}

/// The code a warehouse's non-2xx HTTP status stops a load with.
pub(crate) fn warehouse_http_code(status: u16) -> crate::error::Code {
    use crate::error::codes;
    match status {
        401 => codes::LOAD_WAREHOUSE_AUTH_FAILED,
        403 => codes::LOAD_WAREHOUSE_ACCESS_DENIED,
        404 => codes::LOAD_WAREHOUSE_OBJECT_NOT_FOUND,
        _ => codes::LOAD_WAREHOUSE_REJECTED,
    }
}

/// A warehouse's non-2xx HTTP answer, coded by what its status says went wrong.
pub(crate) fn warehouse_http_error(status: u16, message: String) -> anyhow::Error {
    crate::error::coded(warehouse_http_code(status), message)
}

/// How long `rivet check` waits in all for the warehouse to say whether the place a load writes to exists.
const PROBE_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

/// The place a `load:` block names, found missing or refused, and the code and sentence `rivet load` would stop with.
struct Missing {
    code: crate::error::Code,
    text: String,
}

/// What one warehouse answers: the place is missing or refused, held (`None`), or the question could not be answered.
type Ask = dyn Fn(&plan::LoadTarget, &crate::config::DestinationCredential) -> Result<Option<Missing>>
    + Send
    + Sync;

/// `rivet check`'s read of the warehouse a `load:` block names: a BigQuery dataset, ClickHouse database, or Snowflake database or schema the warehouse does not show, or shows and refuses the load's login, is refused as the load's first statement refuses it.
pub fn probe_load_target(
    config: &crate::config::Config,
    exports: &[crate::config::ExportConfig],
) -> Result<()> {
    probe_with(config, exports, PROBE_BUDGET, Arc::new(ask_warehouse))
}

/// [`probe_load_target`] over `ask`, every question together given `budget` to answer.
fn probe_with(
    config: &crate::config::Config,
    exports: &[crate::config::ExportConfig],
    budget: std::time::Duration,
    ask: Arc<Ask>,
) -> Result<()> {
    let Some(section) = &config.load else {
        return Ok(());
    };
    if seeded!("check-leaves-warehouse-target-unprobed", true, false) {
        return Ok(());
    }
    let deadline = std::time::Instant::now() + budget;
    let mut asked: Vec<crate::config::DestinationCredential> = Vec::new();
    for export in exports {
        if !section
            .target
            .reads_from(export.destination.destination_type)
        {
            continue;
        }
        #[expect(clippy::wildcard_enum_match_arm)]
        let credential = match &section.target {
            plan::LoadTarget::Bigquery { .. } => crate::config::DestinationCredential::choose(
                &export.destination,
                &format!("export '{}'", export.name),
            )?,
            _ => crate::config::DestinationCredential::Ambient,
        };
        if asked.contains(&credential) {
            continue;
        }
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            log::warn!(
                "check: did not ask {} with the credential of export '{}': the {} s `rivet \
                 check` gives the warehouse were spent",
                section.target.place(),
                export.name,
                budget.as_secs()
            );
            continue;
        }
        match ask_within(left, budget, &ask, &section.target, &credential) {
            Ok(Some(Missing { code, text })) => return Err(crate::error::coded(code, text)),
            Ok(None) => {}
            Err(e) => log::warn!(
                "check: could not confirm {} exists ({e:#}); `rivet load` asks the warehouse with \
                 the same credential",
                section.target.place()
            ),
        }
        asked.push(credential);
    }
    Ok(())
}

/// One question to the warehouse on its own thread, so a blackholed endpoint costs `left` and not the retries of its client.
fn ask_within(
    left: std::time::Duration,
    budget: std::time::Duration,
    ask: &Arc<Ask>,
    target: &plan::LoadTarget,
    credential: &crate::config::DestinationCredential,
) -> Result<Option<Missing>> {
    let (tx, rx) = std::sync::mpsc::channel();
    let (ask, target, credential) = (Arc::clone(ask), target.clone(), credential.clone());
    std::thread::spawn(move || {
        let _ = tx.send(ask(&target, &credential));
    });
    rx.recv_timeout(left).map_err(|_| {
        crate::error::coded(
            crate::error::codes::LOAD_WAREHOUSE_UNAVAILABLE,
            format!(
                "no answer within the {} s budget of the check",
                budget.as_secs()
            ),
        )
    })?
}

/// The ClickHouse loader the load and the check both build from a `load:` block.
fn clickhouse_loader(
    url: &crate::secret::Secret,
    database: &str,
    user: &str,
    password_env: &str,
    ca_file: &Option<String>,
    allow_plaintext: bool,
    destination: crate::config::DestinationConfig,
) -> clickhouse::ClickhouseLoader {
    clickhouse::ClickhouseLoader::new(url.expose(), database, user, password_env, destination)
        .ca_file(ca_file.clone())
        .allow_plaintext(allow_plaintext)
}

/// The question `rivet check` puts to the warehouse `target` names, with the login the load uses.
fn ask_warehouse(
    target: &plan::LoadTarget,
    credential: &crate::config::DestinationCredential,
) -> Result<Option<Missing>> {
    match target {
        plan::LoadTarget::Bigquery { project, dataset } => {
            let api = bq_rest::BigQueryApi::for_dataset(project, dataset, credential)?;
            Ok(refused_bigquery_dataset(
                api.dataset_state(dataset)?,
                project,
                dataset,
            ))
        }
        plan::LoadTarget::Clickhouse {
            url,
            database,
            user,
            password_env,
            named_collection: _,
            ca_file,
            allow_plaintext,
        } => {
            let loader = clickhouse_loader(
                url,
                database,
                user,
                password_env,
                ca_file,
                *allow_plaintext,
                Default::default(),
            );
            Ok(refused_clickhouse_database(
                loader.database_state()?,
                database,
                user,
            ))
        }
        plan::LoadTarget::Snowflake {
            account,
            user,
            private_key_path,
            role,
            database,
            schema,
            ..
        } => {
            let login = snowflake_login(
                &|var| crate::host_env::var(var).ok(),
                account,
                user,
                private_key_path,
                role.as_deref(),
            );
            Ok(missing_snowflake_place(
                login.place(database, schema)?,
                database,
                schema,
            ))
        }
    }
}

/// The refusal of a `dataset` the project does not hold, or holds and refuses the credential.
fn refused_bigquery_dataset(
    found: bq_rest::Dataset,
    project: &str,
    dataset: &str,
) -> Option<Missing> {
    match found {
        bq_rest::Dataset::Found(_) => None,
        bq_rest::Dataset::Missing => Some(Missing {
            code: crate::error::codes::LOAD_WAREHOUSE_REJECTED,
            text: format!(
                "BigQuery dataset `{project}:{dataset}` does not exist, so `rivet load` would \
                 fail its first job with `Not found: Dataset`; rivet does not create datasets. \
                 Create it in the location of the staging bucket (`bq mk -d {project}:{dataset}`), \
                 then re-run `rivet check`"
            ),
        }),
        bq_rest::Dataset::Denied(_) => Some(Missing {
            code: warehouse_http_code(403),
            text: format!(
                "BigQuery dataset `{project}:{dataset}` refuses this credential (`datasets.get` \
                 answered `accessDenied`), so `rivet load` would be refused on its first request \
                 with `Access Denied`; the dataset is not missing and `bq mk` is not the remedy. Grant the \
                 credential's principal `roles/bigquery.dataEditor` on the dataset (it holds \
                 `bigquery.datasets.get` and `bigquery.tables.create`) and `roles/bigquery.jobUser` \
                 on the project, then re-run `rivet check`"
            ),
        }),
    }
}

/// The refusal of a ClickHouse `database` the server does not hold, or holds and hides from the user.
fn refused_clickhouse_database(
    state: clickhouse::DatabaseState,
    database: &str,
    user: &str,
) -> Option<Missing> {
    match state {
        clickhouse::DatabaseState::Held => None,
        clickhouse::DatabaseState::Missing(code) => Some(Missing {
            code,
            text: format!(
                "ClickHouse database `{database}` does not exist, so `rivet load` would fail its \
                 first statement with `UNKNOWN_DATABASE`; rivet does not create databases. Create \
                 it (`CREATE DATABASE {database}`) and grant user `{user}` the privileges the load \
                 needs, then re-run `rivet check`"
            ),
        }),
        clickhouse::DatabaseState::Denied(code) => Some(Missing {
            code,
            text: format!(
                "ClickHouse database `{database}` exists but user `{user}` holds no grant on it \
                 (the server answers `ACCESS_DENIED`), so `rivet load` would fail its first \
                 statement with the same refusal; the database is not missing and `CREATE \
                 DATABASE` is not the remedy. Grant the user the privileges the load needs \
                 (`GRANT SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, DROP TABLE, CREATE VIEW, \
                 DROP VIEW ON {database}.* TO {user}`), then re-run `rivet check`"
            ),
        }),
    }
}

/// The refusal of a Snowflake database or schema the login cannot see.
fn missing_snowflake_place(
    found: snowflake::Place,
    database: &str,
    schema: &str,
) -> Option<Missing> {
    let (what, create) = match found {
        snowflake::Place::Held => return None,
        snowflake::Place::NoDatabase => (
            format!("database `{database}`"),
            format!("CREATE DATABASE {database}"),
        ),
        snowflake::Place::NoSchema => (
            format!("schema `{database}.{schema}`"),
            format!("CREATE SCHEMA {database}.{schema}"),
        ),
    };
    Some(Missing {
        code: crate::error::codes::LOAD_WAREHOUSE_REJECTED,
        text: format!(
            "Snowflake {what} is not visible to this login: it does not exist or the role \
             holds no privilege on it, so `rivet load` would fail its first statement; rivet \
             does not create databases or schemas. If it does not exist, create it (`{create}`); \
             if it exists, grant the role usage on it; then re-run `rivet check`"
        ),
    })
}

/// Whether an existing warehouse table is one rivet loaded, per the load ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ownership {
    Own,
    Foreign,
    /// No ledger to ask (a stateless load) — absent BY DESIGN, so proceed with a note.
    Unknown,
    /// A ledger exists and could NOT ANSWER.
    Unreadable,
}

/// Refuse to touch a table rivet did not load; without a ledger, proceed with a note.
fn ensure_own(fqtn: &str, ownership: Ownership, verb: &str) -> Result<()> {
    match ownership {
        Ownership::Own => Ok(()),
        Ownership::Foreign => crate::rivet_bail!(
            crate::error::codes::LOAD_TARGET_NOT_RIVETS,
            "refusing to {verb} `{fqtn}`: it exists, and this state DB's load ledger has no \
             record of a successful rivet load into it — it may hold someone else's data, or \
             what a first rivet load that never completed left behind (such a load consumed no \
             run, so the next load delivers its rows again). Drop or rename it, or load into \
             another table"
        ),
        Ownership::Unreadable => crate::rivet_bail!(
            crate::error::codes::LOAD_LEDGER_UNREADABLE,
            "refusing to {verb} `{fqtn}`: it exists, and the load ledger could not be read to \
             confirm rivet loaded it. This is NOT the stateless case — a ledger is configured \
             and the query failed, so the table may hold someone else's data and the record \
             that would prove otherwise is unavailable. Fix the state backend and re-run; \
             nothing was written"
        ),
        Ownership::Unknown => {
            eprintln!(
                "  note: `{fqtn}` exists and there is no load ledger to confirm rivet loaded it — \
                 proceeding on its shape alone"
            );
            Ok(())
        }
    }
}

/// The question every load asks before its first write.
pub(crate) fn ensure_target_own(
    loader: &dyn TargetLoader,
    table: &str,
    appends: bool,
    ownership: Ownership,
) -> Result<()> {
    if matches!(ownership, Ownership::Own | Ownership::Unknown) {
        return Ok(());
    }
    let (at_table, log) = match appends {
        true => ("replace", Some(format!("{table}__changes"))),
        false => ("overwrite", None),
    };
    let names = std::iter::once((table.to_string(), at_table))
        .chain(log.into_iter().map(|name| (name, "append to")));
    for (name, verb) in names {
        if loader.object_kind(&name)? != ObjectKind::Absent {
            ensure_own(&loader.fqtn(&name), ownership, verb)?;
        }
    }
    Ok(())
}

/// Refuse a whole-table load onto a table that is not rivet's own, differs in shape, or is a view.
fn ensure_overwritable(loader: &dyn TargetLoader, table: &str, ownership: Ownership) -> Result<()> {
    let fqtn = loader.fqtn(table);
    match loader.object_kind(table)? {
        ObjectKind::Absent => Ok(()),
        ObjectKind::Table => {
            ensure_own(&fqtn, ownership, "overwrite")?;
            let Some(shape) = loader.shape() else {
                eprintln!("{}", shape_unverified_note(loader.warehouse(), &fqtn));
                return Ok(());
            };
            if let Some(diff) = shape.table_shape_conflict(table)? {
                crate::rivet_bail!(
                    crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
                    "refusing to overwrite `{fqtn}`: {diff}. A warehouse table cannot change \
                     its partitioning or clustering in place — drop or rename it, or align the \
                     config with it"
                );
            }
            Ok(())
        }
        ObjectKind::View => crate::rivet_bail!(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            "refusing to overwrite `{fqtn}`: it is a view over `{fqtn}__changes`, the change log \
             of an earlier incremental or CDC load, and this run holds the whole table (a full \
             load, or an incremental run with no cursor to resume from) — a full pass cannot be \
             appended to a change log. To start over, drop the view and `{fqtn}__changes`; to \
             keep the log, resume the incremental cursor"
        ),
        ObjectKind::Other => {
            crate::rivet_bail!(
                crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
                "refusing to overwrite `{fqtn}`: it exists and is neither a table nor a view"
            )
        }
    }
}

pub(crate) use crate::types::ident::{is_safe_load_ident, latin_fold};

/// Refuse any Parquet URI that can't be splice-safely single-quoted into the warehouse load statement.
fn ensure_safe_load_uris(uris: &[String]) -> Result<()> {
    for u in uris {
        if let Some(bad) = u
            .chars()
            .find(|&c| c == '\'' || c == '\\' || c == '*' || c.is_control())
        {
            crate::rivet_bail!(
                crate::error::codes::LOAD_STAGING_OBJECT_UNSAFE,
                "refusing to load: Parquet URI `{}` contains {:?}, which is unsafe to splice \
                 into the warehouse load statement — the loader single-quotes URIs without \
                 escaping. rivet names its own parts safely, so this URI was not produced by a \
                 normal export; investigate the staging bucket before re-running.",
                u.escape_default(),
                bad
            );
        }
    }
    Ok(())
}

/// Refuse a load whose specs can't materialize.
fn validate_specs(table: &str, specs: &[TargetColumnSpec]) -> Result<()> {
    if specs.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "no column specs for `{table}` — nothing to build a schema from"
        );
    }
    if table.is_empty() || !table.split('.').all(is_safe_load_ident) {
        crate::rivet_bail!(
            crate::error::codes::LOAD_IDENTIFIER_UNSAFE,
            "cannot load: target table `{}` is not a plain (optionally dotted) SQL identifier — \
             the loader splices it into DDL/COPY.",
            table.escape_default()
        );
    }
    for s in specs {
        if !is_safe_load_ident(&s.column_name) {
            crate::rivet_bail!(
                crate::error::codes::LOAD_IDENTIFIER_UNSAFE,
                "cannot load `{table}`: column name `{}` is not a plain SQL identifier \
                 ([A-Za-z_][A-Za-z0-9_]*) — the warehouse loader splices it into DDL/COPY. \
                 Rename the column in the source, or alias it in the export's `query:` \
                 (a CDC export has no query to alias it in).",
                s.column_name.escape_default()
            );
        }
    }
    let failed: Vec<&str> = specs
        .iter()
        .filter(|s| s.status == TargetStatus::Fail)
        .map(|s| s.column_name.as_str())
        .collect();
    if !failed.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::LOAD_COLUMN_TYPE_UNSUPPORTED,
            "cannot load `{table}`: {} column(s) do not map to the warehouse: {}",
            failed.len(),
            failed.join(", ")
        );
    }
    Ok(())
}

/// **Batch load driver.** Materialize `table` from `uris`, gate the landed rows against `expected_rows` (the reconciled file count.
#[allow(private_interfaces)]
pub fn run_load(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
    uris: &[String],
    expected_rows: Option<u64>,
    cleanup: Option<(&GcsStore, &Cleanup)>,
    ownership: Ownership,
) -> Result<LoadReport> {
    before_write(whole_table_preflight(
        loader,
        table,
        specs,
        uris,
        expected_rows,
        ownership,
    ))?;

    let rows_loaded = loader.materialize(table, specs, uris, expected_rows)?;
    check_loaded_rows(&loader.fqtn(table), rows_loaded, expected_rows)?;

    let source_cleaned = maybe_cleanup(cleanup);
    Ok(LoadReport {
        rows_loaded,
        target_table: loader.fqtn(table),
        source_cleaned,
    })
}

/// Refuse a whole-table load that landed another row count than its runs declare.
pub(crate) fn check_loaded_rows(fqtn: &str, rows_loaded: u64, expected: Option<u64>) -> Result<()> {
    if let Some(expected) = expected
        && rows_loaded != expected
    {
        crate::rivet_bail!(
            crate::error::codes::LOAD_COUNT_MISMATCH,
            "count validation failed for `{fqtn}`: loaded {rows_loaded} rows, expected {expected} — \
             NOT cleaning up source; investigate before re-running"
        );
    }
    Ok(())
}

/// Everything a whole-table load checks before it writes.
fn whole_table_preflight(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
    uris: &[String],
    expected_rows: Option<u64>,
    ownership: Ownership,
) -> Result<()> {
    if uris.is_empty() && expected_rows != Some(0) {
        crate::rivet_bail!(
            crate::error::codes::LOAD_RUN_NOT_LOADABLE,
            "no Parquet files to load into `{table}`, though its runs declare {} row(s) — \
             refusing rather than emptying the table. The staged parts are gone (a bucket \
             lifecycle rule or a manual cleanup?): re-run the export, then load.",
            expected_rows.map_or_else(|| "an unknown number of".to_string(), |n| n.to_string())
        );
    }
    ensure_safe_load_uris(uris)?;
    validate_specs(table, specs)?;
    ensure_overwritable(loader, table, ownership)
}

/// **CDC load driver.** Append the change log, gate the appended delta against `expected_delta` (`None` skips the gate), (re)build the current-state dedup view, then clean up the source.
#[allow(clippy::too_many_arguments, private_interfaces)]
/// The shared append-log + dedup-view driver for the two append modes (CDC and incremental).
fn append_and_view(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
    uris: &[String],
    pk: &[String],
    expected_delta: Option<u64>,
    cleanup: Option<(&GcsStore, &Cleanup)>,
    ownership: Ownership,
    rebuild_changelog: bool,
    label: &str,
    build_view: impl FnOnce(&dyn TargetLoader) -> Result<()>,
) -> Result<CdcLoadReport> {
    before_write(append_preflight(loader, table, specs, uris, pk, label))?;

    if let Some(rows) = adopt_full_load_table(loader, table, specs, ownership, rebuild_changelog)? {
        crate::test_hook::maybe_panic_at("load_after_adopt");
        eprintln!(
            "  note: `{}` held {rows} rows from an earlier full load — it is now `{}`, the change \
             log this load appends to, and the name becomes the current-state view",
            loader.fqtn(table),
            loader.fqtn(&format!("{table}__changes"))
        );
    }
    settle_changelog_shape(loader, table, rebuild_changelog)?;

    let rows_appended = loader.append_changelog(table, specs, uris, pk)?;

    if let Some(expected) = expected_delta
        && rows_appended != expected
    {
        crate::rivet_bail!(
            crate::error::codes::LOAD_COUNT_MISMATCH,
            "{label} count validation failed for `{}__changes`: appended {rows_appended} rows, \
             expected {expected} from the run manifests — investigate before trusting the view",
            table
        );
    }

    build_view(loader)?;
    crate::test_hook::maybe_panic_at("load_after_append");
    let source_cleaned = maybe_cleanup(cleanup);

    Ok(CdcLoadReport {
        rows_appended,
        changes_table: loader.fqtn(&format!("{table}__changes")),
        target: loader.fqtn(table),
        target_kind: ChangelogTarget::View,
        source_cleaned,
        baseline: None,
    })
}

/// Everything an append checks before it writes.
fn append_preflight(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
    uris: &[String],
    pk: &[String],
    label: &str,
) -> Result<()> {
    if uris.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "no Parquet URIs to append into `{table}__changes`"
        );
    }
    ensure_safe_load_uris(uris)?;
    if pk.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::LOAD_PRIMARY_KEY_MISSING,
            "{label} load of `{table}` needs a primary key for the dedup view — add \
             `pk: [<column>]` under the export's `load:` block (no --pk flag exists)"
        );
    }
    for c in pk {
        if !is_safe_load_ident(c) {
            crate::rivet_bail!(
                crate::error::codes::LOAD_IDENTIFIER_UNSAFE,
                "cannot load `{table}`: primary-key column `{}` is not a plain SQL identifier \
                 ([A-Za-z_][A-Za-z0-9_]*) — it is spliced into the dedup view's PARTITION BY. \
                 Rename or alias it in the export.",
                c.escape_default()
            );
        }
    }
    validate_specs(&format!("{table}__changes"), specs)?;
    let leftovers = match loader.shape() {
        Some(shape) => shape.rebuild_leftovers(table)?,
        None => Vec::new(),
    };
    if !leftovers.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            "{}",
            leftovers_refusal(&loader.fqtn(&format!("{table}__changes")), &leftovers)
        );
    }
    Ok(())
}

/// Turn a table an earlier whole-table load left at the view's name into `<table>__changes` by renaming it.
pub(crate) fn adopt_full_load_table(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
    ownership: Ownership,
    rebuild: bool,
) -> Result<Option<u64>> {
    if !before_write(adoptable(loader, table, specs, ownership))? {
        return Ok(None);
    }
    if !rebuild
        && let Some(shape) = loader.shape()
        && let Some(ChangelogDrift::Partition {
            existing,
            declared,
            bytes,
        }) = before_write(shape.adoption_drift(table))?
    {
        return Err(refused(
            crate::error::codes::LOAD_CHANGELOG_PARTITION_CHANGED,
            adoption_refusal(
                &loader.fqtn(table),
                &loader.fqtn(&format!("{table}__changes")),
                &existing,
                &declared,
                bytes,
            ),
        ));
    }
    let changes = format!("{table}__changes");
    let rows = before_write(loader.row_count(table))?;
    loader.adopt_as_changelog(table)?;
    let after = loader.row_count(&changes)?;
    if after != rows {
        crate::rivet_bail!(
            crate::error::codes::LOAD_COPY_COUNT_MISMATCH,
            "`{}` holds {after} rows but `{}` held {rows} before the rename — investigate before \
             re-running",
            loader.fqtn(&changes),
            loader.fqtn(table)
        );
    }
    Ok(Some(rows))
}

/// Whether `<table>` is a whole-table load this append may turn into its change log.
fn adoptable(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
    ownership: Ownership,
) -> Result<bool> {
    if loader.object_kind(table)? != ObjectKind::Table {
        seeded!(
            "load-append-writes-before-asking",
            (),
            ensure_target_own(loader, table, true, ownership)?
        );
        return Ok(false);
    }
    let changes = format!("{table}__changes");
    if loader.object_kind(&changes)? != ObjectKind::Absent {
        crate::rivet_bail!(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            "cannot load `{}`: it is a table and `{}` already exists, so this is not an untouched \
             full load — refusing to guess which one holds the data. Keep one: drop the table, or \
             rename it aside and re-run.",
            loader.fqtn(table),
            loader.fqtn(&changes)
        );
    }
    ensure_own(&loader.fqtn(table), ownership, "turn into a change log")?;
    let names: Vec<&str> = specs
        .iter()
        .map(|s| s.column_name.as_str())
        .filter(|c| !cdc::is_meta_column(c))
        .collect();
    let (total, matched) = loader.column_overlap(table, &names)?;
    #[expect(clippy::as_conversions)]
    if total != matched || matched != names.len() as u64 {
        crate::rivet_bail!(
            crate::error::codes::LOAD_ADOPTION_COLUMN_MISMATCH,
            "cannot turn `{}` (a table from an earlier full load) into the change-log \
             baseline: it has {total} column(s), {matched} of the export's {} — the view over \
             it would not match the export. Align the two and re-run: add the export's new \
             column(s) to the table (ALTER TABLE … ADD COLUMN; its rows read NULL there) or \
             restore the ones the export dropped. Do not rename the table aside: its run is \
             already recorded as loaded, so the view would drop every row it holds.",
            loader.fqtn(table),
            names.len()
        );
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments, private_interfaces)]
pub fn run_load_cdc(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
    uris: &[String],
    pk: &[String],
    engine: cdc::SourceEngine,
    expected_delta: Option<u64>,
    cleanup: Option<(&GcsStore, &Cleanup)>,
    ownership: Ownership,
    rebuild_changelog: bool,
) -> Result<CdcLoadReport> {
    append_and_view(
        loader,
        table,
        specs,
        uris,
        pk,
        expected_delta,
        cleanup,
        ownership,
        rebuild_changelog,
        "CDC",
        |l| {
            let pk_refs: Vec<&str> = pk.iter().map(String::as_str).collect();
            l.create_current_view(table, &pk_refs, &cdc::CompactOrder::Cdc(engine))
        },
    )
}

/// Append a base-and-buffer stream's change Parquet into `<table>__changes`.
#[allow(clippy::too_many_arguments, private_interfaces)]
pub fn run_load_buffer(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
    uris: &[String],
    pk: &[String],
    expected_delta: Option<u64>,
    cleanup: Option<(&GcsStore, &Cleanup)>,
    ownership: Ownership,
    label: &str,
) -> Result<CdcLoadReport> {
    before_write(append_preflight(loader, table, specs, uris, pk, label))?;
    seeded!(
        "load-append-writes-before-asking",
        Ok(()),
        before_write(ensure_target_own(loader, table, true, ownership))
    )?;
    let rows_appended = loader.append_changelog(table, specs, uris, pk)?;
    if let Some(expected) = expected_delta
        && rows_appended != expected
    {
        crate::rivet_bail!(
            crate::error::codes::LOAD_COUNT_MISMATCH,
            "{label} count validation failed for `{}__changes`: appended {rows_appended} rows, \
             expected {expected} from the run manifests — investigate before compacting",
            table
        );
    }
    let source_cleaned = maybe_cleanup(cleanup);
    Ok(CdcLoadReport {
        rows_appended,
        changes_table: loader.fqtn(&format!("{table}__changes")),
        target: loader.fqtn(table),
        target_kind: ChangelogTarget::Base,
        source_cleaned,
        baseline: None,
    })
}

/// Load an INCREMENTAL export's delta: APPEND the parquet into `<table>__changes` (reusing the CDC changelog append.
#[allow(clippy::too_many_arguments, private_interfaces)]
pub fn run_load_incremental(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
    uris: &[String],
    pk: &[String],
    cursor_column: &str,
    expected_delta: Option<u64>,
    cleanup: Option<(&GcsStore, &Cleanup)>,
    ownership: Ownership,
    rebuild_changelog: bool,
) -> Result<CdcLoadReport> {
    before_write(cursor_preflight(table, specs, cursor_column))?;
    append_and_view(
        loader,
        table,
        specs,
        uris,
        pk,
        expected_delta,
        cleanup,
        ownership,
        rebuild_changelog,
        "incremental",
        |l| {
            let pk_refs: Vec<&str> = pk.iter().map(String::as_str).collect();
            l.create_current_view(
                table,
                &pk_refs,
                &cdc::CompactOrder::Cursor(cursor_column.to_string()),
            )
        },
    )
}

/// The cursor the dedup view orders by must be named and exported.
fn cursor_preflight(table: &str, specs: &[TargetColumnSpec], cursor_column: &str) -> Result<()> {
    if cursor_column.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_MODE_SETTING_INVALID,
            "incremental load of `{table}` needs a cursor column (the export's `cursor_column:`) \
             for the dedup view's latest-per-PK ordering"
        );
    }
    if !specs.iter().any(|s| s.column_name == cursor_column) {
        let cols: Vec<&str> = specs.iter().map(|s| s.column_name.as_str()).collect();
        crate::rivet_bail!(
            crate::error::codes::LOAD_KEY_COLUMN_INVALID,
            "incremental load of `{table}`: cursor_column `{cursor_column}` is not one of the \
             exported columns [{}] — add it to the export's SELECT so the dedup view can order \
             the change log by it",
            cols.join(", ")
        );
    }
    Ok(())
}

/// Split a `gs://bucket/path` URI into `(bucket, bucket-relative path)`.
pub(crate) fn split_object_uri(uri: &str) -> Result<(&str, &str)> {
    let (bucket, key) = ["gs://", "s3://", "az://"]
        .iter()
        .find_map(|s| uri.strip_prefix(s))
        .and_then(|rest| rest.split_once('/'))
        .with_context(|| format!("not a `gs://`, `s3://` or `az://` bucket/path URI: {uri}"))?;
    if key.trim_matches('/').is_empty() {
        crate::rivet_bail!(
            crate::error::codes::LOAD_STAGING_PREFIX_INVALID,
            "refusing a bucket-root staging prefix `{uri}`: a load stages into and cleans up a \
             DEDICATED prefix, so an empty prefix would list/delete the whole bucket. Set a \
             non-empty `destination.prefix`, and put any `{{partition}}` token AFTER a literal \
             segment (e.g. `exports/{{partition}}/`, not `{{partition}}/`)."
        );
    }
    Ok((bucket, key))
}

/// The URI scheme the load layer writes for a destination's parts: `gs`, `s3` or `az`.
pub(crate) fn uri_scheme(t: crate::config::DestinationType) -> &'static str {
    #[expect(clippy::wildcard_enum_match_arm)]
    match t {
        crate::config::DestinationType::S3 => "s3",
        crate::config::DestinationType::Azure => "az",
        _ => "gs",
    }
}

/// The scheme of a load URI (`gs` for `gs://b/k`).
pub(crate) fn scheme_of(uri: &str) -> &str {
    uri.split("://").next().unwrap_or("gs")
}

/// Open the one [`GcsStore`] a load reuses for reconcile, URI listing, and post-gate cleanup.
#[allow(private_interfaces)]
pub fn open_store(dest: &crate::config::DestinationConfig) -> Result<GcsStore> {
    GcsStore::new(dest)
}

/// The one place a resolved plan's [`LoadTarget`](plan::LoadTarget) maps to a concrete [`TargetLoader`] adapter.
pub fn build_loader(
    plan: &plan::LoadPlan,
    run_id: &str,
    journal: &result::JobJournal,
) -> Box<dyn TargetLoader> {
    use plan::LoadTarget;
    let load = &plan.load;
    match &load.target {
        LoadTarget::Bigquery { project, dataset } => Box::new(
            build_bigquery_loader(
                project,
                dataset,
                plan.partition.as_ref(),
                &plan.clustering,
                run_id,
            )
            .staged_under(plan.destination.clone())
            .layout(plan.layout)
            .renamed(plan.renames.clone())
            .journaled(journal.clone()),
        ),
        LoadTarget::Snowflake {
            account,
            user,
            private_key_path,
            role,
            warehouse,
            database,
            schema,
            storage_integration,
        } => {
            let mut l = snowflake_login(
                &|var| crate::host_env::var(var).ok(),
                account,
                user,
                private_key_path,
                role.as_deref(),
            );
            l.warehouse = warehouse.clone();
            l.database = database.clone();
            l.schema = schema.clone();
            l.storage_integration = storage_integration.clone();
            l.cluster_by = plan.clustering.columns().to_vec();
            l.partition_expr = plan.partition.as_ref().map(|p| p.expr.clone());
            l.run_id = Some(run_id.to_string());
            l.layout = plan.layout;
            l.gcs_url = plan.gcs_prefix.replacen("gs://", "gcs://", 1);
            Box::new(l)
        }
        LoadTarget::Clickhouse {
            url,
            database,
            user,
            password_env,
            named_collection,
            ca_file,
            allow_plaintext,
        } => Box::new(
            clickhouse_loader(
                url,
                database,
                user,
                password_env,
                ca_file,
                *allow_plaintext,
                plan.destination.clone(),
            )
            .named_collection(named_collection.clone())
            .cluster_by(plan.clustering.columns().to_vec())
            .partition_by(plan.partition.as_ref().map(|p| p.expr.clone()))
            .cdc(plan.mode == plan::LoadMode::Cdc)
            .journaled(journal.clone()),
        ),
    }
}

/// A Snowflake loader signed in with the configured login, each of which RIVET_SNOWFLAKE_ACCOUNT, _USER, _KEY and _ROLE overrides when set and not blank.
fn snowflake_login(
    from_env: &dyn Fn(&str) -> Option<String>,
    account: &str,
    user: &str,
    private_key_path: &str,
    role: Option<&str>,
) -> SnowflakeLoader {
    let set = |var: &str| from_env(var).filter(|v| !v.trim().is_empty());
    let pick = |var: &str, configured: &str| set(var).unwrap_or_else(|| configured.to_string());
    let mut l = SnowflakeLoader::new(
        &pick("RIVET_SNOWFLAKE_ACCOUNT", account),
        &pick("RIVET_SNOWFLAKE_USER", user),
        &pick("RIVET_SNOWFLAKE_KEY", private_key_path),
    );
    l.role = set("RIVET_SNOWFLAKE_ROLE").or_else(|| role.map(str::to_string));
    l
}

/// Wire a [`BigQueryLoader`] from a resolved plan's fields — `partition` and `cluster_by` applied ONLY when set.
fn build_bigquery_loader(
    project: &str,
    dataset: &str,
    partition: Option<&plan::TablePartition>,
    clustering: &plan::Clustering,
    run_id: &str,
) -> BigQueryLoader {
    let mut l = BigQueryLoader::new(project, dataset).run_id(run_id);
    if let Some(part) = partition {
        l = l.partition(part.clone());
    }
    if !clustering.columns().is_empty() || clustering.is_written() {
        l.clustering = clustering.clone();
    }
    l
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::load::bq_rest::stand::StandApi as _;

    /// The four login env vars win over the config when set and not blank; the config holds otherwise.
    #[test]
    fn the_snowflake_login_env_vars_override_the_config_unless_blank() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |var: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| *k == var)
                    .map(|(_, v)| v.to_string())
            }
        };
        let seen = |l: &SnowflakeLoader| {
            (
                l.account.clone(),
                l.user.clone(),
                l.private_key_path.clone(),
                l.role.clone(),
            )
        };
        let configured = (
            "acct".into(),
            "USR".into(),
            "/k.p8".into(),
            Some("R".into()),
        );
        let none = env(&[]);
        assert_eq!(
            seen(&snowflake_login(&none, "acct", "USR", "/k.p8", Some("R"))),
            configured
        );
        let blank = env(&[
            ("RIVET_SNOWFLAKE_ACCOUNT", " "),
            ("RIVET_SNOWFLAKE_USER", ""),
            ("RIVET_SNOWFLAKE_KEY", "  "),
            ("RIVET_SNOWFLAKE_ROLE", ""),
        ]);
        assert_eq!(
            seen(&snowflake_login(&blank, "acct", "USR", "/k.p8", Some("R"))),
            configured
        );
        let set = env(&[
            ("RIVET_SNOWFLAKE_ACCOUNT", "org-env"),
            ("RIVET_SNOWFLAKE_USER", "ENVUSR"),
            ("RIVET_SNOWFLAKE_KEY", "/env.p8"),
            ("RIVET_SNOWFLAKE_ROLE", "ENVROLE"),
        ]);
        assert_eq!(
            seen(&snowflake_login(&set, "acct", "USR", "/k.p8", None)),
            (
                "org-env".into(),
                "ENVUSR".into(),
                "/env.p8".into(),
                Some("ENVROLE".into())
            )
        );
        assert_eq!(snowflake_login(&none, "a", "u", "/k", None).role, None);
    }

    /// ClickHouse's note says what it does compare (the log's partition); the others say nothing is.
    #[test]
    fn the_shape_note_says_what_each_warehouse_compares() {
        let ch = shape_unverified_note(cdc::Warehouse::ClickHouse, "d.t__changes");
        assert!(
            ch.contains("refuses a change log whose declared partition differs")
                && !ch.contains("no shape control"),
            "{ch}"
        );
        let sf = shape_unverified_note(cdc::Warehouse::Snowflake, "d.t__changes");
        assert!(sf.contains("has no shape control here"), "{sf}");
    }

    fn report(rows: u64, jobs: usize, had: bool) -> CompactReport {
        CompactReport {
            base: "b".into(),
            changes_rows: rows,
            merge_jobs: jobs,
            had_buffer: had,
        }
    }

    #[test]
    fn recovered_work_is_reported_on_every_arm() {
        let r = report(5, 2, true).with_recovered(3, 1);
        assert_eq!((r.changes_rows, r.merge_jobs, r.had_buffer), (8, 3, true));
        let r = report(5, 2, true).with_recovered(0, 0);
        assert_eq!((r.changes_rows, r.merge_jobs, r.had_buffer), (5, 2, true));
        let r = report(0, 0, false).with_recovered(0, 0);
        assert!(!r.had_buffer, "no recovery, no buffer");
    }

    #[test]
    fn a_recovered_leftover_alone_marks_had_buffer() {
        assert!(report(0, 0, false).with_recovered(3, 1).had_buffer);
    }

    use std::cell::RefCell;

    /// A fake warehouse's record of the calls that changed it, shared with the test.
    pub(crate) type Journal = std::rc::Rc<RefCell<Vec<String>>>;

    /// What a fake warehouse runs when a name is probed.
    type ProbeHook = Box<dyn Fn(&str)>;

    /// Records every call and returns a canned row count.
    #[derive(Default)]
    pub(crate) struct FakeLoader {
        rows: u64,
        materialized: RefCell<Vec<String>>,
        appended: RefCell<Vec<String>>,
        views: RefCell<Vec<String>>,
        kinds: RefCell<std::collections::HashMap<String, ObjectKind>>,
        /// Make `object_kind` FAIL — the shape a 503, a quota error or expired credentials takes at a metadata probe.
        pub(crate) kind_error: Option<String>,
        counts: RefCell<std::collections::HashMap<String, u64>>,
        overlap: Option<(u64, u64)>,
        prior_changes: bool,
        /// The column names each `column_overlap` was asked about.
        overlap_asked: RefCell<Vec<String>>,
        shape_conflict: Option<String>,
        drift: RefCell<Option<ChangelogDrift>>,
        leftovers: Vec<String>,
        /// A warehouse without shape control (the Snowflake shape).
        shapeless: bool,
        calls: RefCell<Vec<String>>,
        /// Every call that changes the warehouse, shared so a test keeps reading it after the loader is boxed.
        writes: Journal,
        /// Runs at each `object_kind` probe: what a test observes, or dies at, mid-load.
        on_probe: Option<ProbeHook>,
        /// Runs at each call that changes the warehouse: the extract that commits while the jobs run.
        on_write: Option<ProbeHook>,
        /// The dialect the fake speaks; BigQuery when unset.
        dialect: Option<cdc::Warehouse>,
    }

    impl FakeLoader {
        /// A loader whose metadata probe will not ANSWER — a 503, a quota error, an expired credential.
        pub(crate) fn with_kind(self, table: &str, kind: ObjectKind) -> Self {
            self.kinds.borrow_mut().insert(table.into(), kind);
            self
        }

        pub(crate) fn probe_fails(reason: &str) -> Self {
            Self {
                kind_error: Some(reason.to_string()),
                ..Default::default()
            }
        }

        /// Say how many rows `table` holds.
        pub(crate) fn with_rows(self, table: &str, rows: u64) -> Self {
            self.counts.borrow_mut().insert(table.into(), rows);
            self
        }

        /// Speak `warehouse`'s dialect.
        pub(crate) fn speaking(mut self, warehouse: cdc::Warehouse) -> Self {
            self.dialect = Some(warehouse);
            self
        }

        /// Run `hook` at every `object_kind` probe.
        pub(crate) fn probing(mut self, hook: impl Fn(&str) + 'static) -> Self {
            self.on_probe = Some(Box::new(hook));
            self
        }

        /// Run `hook` at every call that changes the warehouse.
        pub(crate) fn writing(mut self, hook: impl Fn(&str) + 'static) -> Self {
            self.on_write = Some(Box::new(hook));
            self
        }

        /// The shared record of every call that changed the warehouse.
        pub(crate) fn writes(&self) -> Journal {
            self.writes.clone()
        }

        fn wrote(&self, what: String) {
            if let Some(hook) = &self.on_write {
                hook(&what);
            }
            self.writes.borrow_mut().push(what);
        }
    }

    impl ShapeControl for FakeLoader {
        fn table_shape_conflict(&self, _table: &str) -> Result<Option<String>> {
            Ok(self.shape_conflict.clone())
        }
        fn changelog_drift(&self, _table: &str) -> Result<Option<ChangelogDrift>> {
            Ok(self.drift.borrow().clone())
        }
        fn adoption_drift(&self, _table: &str) -> Result<Option<ChangelogDrift>> {
            Ok(self.drift.borrow().clone())
        }
        fn recluster_changelog(&self, table: &str) -> Result<()> {
            self.wrote(format!("recluster {table}"));
            self.calls.borrow_mut().push(format!("recluster {table}"));
            *self.drift.borrow_mut() = None;
            Ok(())
        }
        fn rebuild_changelog(&self, table: &str) -> Result<()> {
            self.wrote(format!("rebuild {table}"));
            self.calls.borrow_mut().push(format!("rebuild {table}"));
            *self.drift.borrow_mut() = None;
            Ok(())
        }
        fn rebuild_leftovers(&self, _table: &str) -> Result<Vec<String>> {
            Ok(self.leftovers.clone())
        }
    }

    impl TargetLoader for FakeLoader {
        fn shape(&self) -> Option<&dyn ShapeControl> {
            if self.shapeless { None } else { Some(self) }
        }

        fn fqtn(&self, table: &str) -> String {
            format!("db.{table}")
        }

        fn changes_has_prior_changes(&self, _table: &str) -> Result<bool> {
            Ok(self.prior_changes)
        }
        fn object_kind(&self, table: &str) -> Result<ObjectKind> {
            if let Some(hook) = &self.on_probe {
                hook(table);
            }
            if let Some(e) = &self.kind_error {
                anyhow::bail!("{e}");
            }
            Ok(self
                .kinds
                .borrow()
                .get(table)
                .copied()
                .unwrap_or(ObjectKind::Absent))
        }
        fn column_overlap(&self, _table: &str, names: &[&str]) -> Result<(u64, u64)> {
            self.overlap_asked.borrow_mut().push(names.join(","));
            let n = u64::try_from(names.len()).unwrap();
            Ok(self.overlap.unwrap_or((n, n)))
        }
        fn row_count(&self, table: &str) -> Result<u64> {
            Ok(self.counts.borrow().get(table).copied().unwrap_or(0))
        }
        fn adopt_as_changelog(&self, table: &str) -> Result<()> {
            self.wrote(format!("adopt {table}"));
            self.calls.borrow_mut().push(format!("adopt {table}"));
            let rows = self.row_count(table)?;
            let changes = format!("{table}__changes");
            self.kinds.borrow_mut().remove(table);
            self.kinds
                .borrow_mut()
                .insert(changes.clone(), ObjectKind::Table);
            self.counts.borrow_mut().insert(changes, rows);
            Ok(())
        }
        fn materialize(
            &self,
            table: &str,
            _: &[TargetColumnSpec],
            _: &[String],
            _: Option<u64>,
        ) -> Result<u64> {
            self.wrote(format!("materialize {table}"));
            self.kinds
                .borrow_mut()
                .insert(table.into(), ObjectKind::Table);
            self.materialized.borrow_mut().push(table.into());
            Ok(self.rows)
        }
        fn append_changelog(
            &self,
            table: &str,
            _: &[TargetColumnSpec],
            _: &[String],
            _: &[String],
        ) -> Result<u64> {
            self.wrote(format!("append {table}"));
            self.calls.borrow_mut().push(format!("append {table}"));
            self.appended.borrow_mut().push(table.into());
            Ok(self.rows)
        }
        fn warehouse(&self) -> cdc::Warehouse {
            self.dialect.unwrap_or(cdc::Warehouse::BigQuery)
        }
        fn flag_absent_from_buffer(
            &self,
            table: &str,
            _: &[TargetColumnSpec],
            _: &[String],
        ) -> Result<u64> {
            self.wrote(format!("flag absent {table}"));
            Ok(2)
        }
        fn create_view(&self, table: &str, _view_sql: &str) -> Result<()> {
            self.wrote(format!("view {table}"));
            self.views.borrow_mut().push(table.into());
            Ok(())
        }
    }

    fn full_load_left(rows: u64) -> FakeLoader {
        let f = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        f.kinds.borrow_mut().insert("t".into(), ObjectKind::Table);
        f.counts.borrow_mut().insert("t".into(), rows);
        f
    }

    fn load_incremental(f: &FakeLoader) -> Result<CdcLoadReport> {
        load_incremental_as(f, Ownership::Own)
    }

    fn load_incremental_as(f: &FakeLoader, ownership: Ownership) -> Result<CdcLoadReport> {
        load_incremental_with(f, ownership, false)
    }

    fn load_incremental_with(
        f: &FakeLoader,
        ownership: Ownership,
        rebuild: bool,
    ) -> Result<CdcLoadReport> {
        run_load_incremental(
            f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".to_string()],
            "id",
            Some(3),
            None,
            ownership,
            rebuild,
        )
    }

    pub(crate) fn calls(f: &FakeLoader) -> Vec<String> {
        f.calls.borrow().clone()
    }

    /// A fake for a driver-level test in a SIBLING module (`orchestrate` drives the load envelope).
    pub(crate) fn fake_loader(rows: u64) -> FakeLoader {
        FakeLoader {
            rows,
            ..Default::default()
        }
    }

    /// [`fake_loader`] whose `table` holds `rows` rows.
    pub(crate) fn fake_loader_holding(table: &str, rows: u64) -> FakeLoader {
        let f = fake_loader(0);
        f.counts.borrow_mut().insert(table.to_string(), rows);
        f
    }

    fn changelog_with(drift: ChangelogDrift) -> FakeLoader {
        let f = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        f.kinds
            .borrow_mut()
            .insert("t__changes".into(), ObjectKind::Table);
        *f.drift.borrow_mut() = Some(drift);
        f
    }

    #[test]
    fn a_changed_clustering_of_the_changelog_is_applied_before_the_append() {
        let f = changelog_with(ChangelogDrift::Cluster {
            existing: vec!["id".into()],
            declared: vec!["v".into()],
        });
        load_incremental(&f).unwrap();
        assert_eq!(calls(&f), ["recluster t", "append t"]);
    }

    #[test]
    fn a_changed_partition_of_the_changelog_is_refused_until_a_rebuild_is_asked_for() {
        let drift = || ChangelogDrift::Partition {
            existing: "`ts` by day".into(),
            declared: "`ts` by month".into(),
            bytes: Some(3 * 1024 * 1024 * 1024 + 512 * 1024 * 1024),
        };
        let f = changelog_with(drift());
        let err = format!("{:#}", load_incremental(&f).unwrap_err());
        assert!(
            err.contains(
                "`db.t__changes` is partitioned by `ts` by day, the load declares `ts` by month"
            ),
            "{err}"
        );
        assert!(
            err.contains("--rebuild-changelog") && err.contains("3.5 GB"),
            "{err}"
        );
        assert!(calls(&f).is_empty(), "nothing appended: {:?}", calls(&f));
        assert!(
            load_incremental(&changelog_with(drift()))
                .unwrap_err()
                .is::<Refused>(),
            "a refusal before the write is typed"
        );

        let f = changelog_with(drift());
        load_incremental_with(&f, Ownership::Own, true).unwrap();
        assert_eq!(calls(&f), ["rebuild t", "append t"]);
    }

    /// The ledger tells a stop before the write (never makes the table rivet's own) from a failure after it (may have) by the error's type.
    #[test]
    fn a_stop_before_the_write_is_typed_and_a_failure_after_it_is_not() {
        let stops: Vec<(&str, anyhow::Error)> = vec![
            (
                "foreign full table",
                full_load(&full_load_left(5), Ownership::Foreign).unwrap_err(),
            ),
            (
                "shape conflict",
                full_load(
                    &FakeLoader {
                        shape_conflict: Some("it is clustered on `v`".into()),
                        ..full_load_left(5)
                    },
                    Ownership::Own,
                )
                .unwrap_err(),
            ),
            (
                "foreign table on the append path",
                load_incremental_as(&full_load_left(5), Ownership::Foreign).unwrap_err(),
            ),
            (
                "rebuild leftovers",
                load_incremental(&FakeLoader {
                    rows: 3,
                    leftovers: vec!["db.t__changes__old".into()],
                    ..Default::default()
                })
                .unwrap_err(),
            ),
            (
                "no key",
                run_load_incremental(
                    &FakeLoader::default(),
                    "t",
                    &spec(TargetStatus::Ok),
                    &uris(),
                    &[],
                    "updated_at",
                    None,
                    None,
                    Ownership::Own,
                    false,
                )
                .unwrap_err(),
            ),
        ];
        for (what, err) in &stops {
            assert!(err.is::<Refused>(), "{what} must stop as Refused: {err:#}");
        }
        let foreign = format!("{:#}", stops[0].1);
        assert!(
            foreign.contains("no record of a successful rivet load"),
            "{foreign}"
        );

        let wrote = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        let err = run_load(
            &wrote,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            Some(99),
            None,
            Ownership::Own,
        )
        .unwrap_err();
        assert_eq!(*wrote.materialized.borrow(), ["t"]);
        assert!(
            !err.is::<Refused>(),
            "the count gate fails AFTER the write: {err:#}"
        );
        assert!(format!("{err:#}").contains("count validation failed"));
    }

    #[test]
    fn an_interrupted_rebuild_is_refused_before_anything_else() {
        let f = FakeLoader {
            rows: 3,
            leftovers: vec!["db.t__changes__old".into()],
            ..Default::default()
        };
        let err = format!("{:#}", load_incremental(&f).unwrap_err());
        assert!(
            err.contains("interrupted") && err.contains("`db.t__changes__old`"),
            "{err}"
        );
        assert!(calls(&f).is_empty());
    }

    #[test]
    fn a_warehouse_without_shape_control_proceeds_and_never_reshapes() {
        let f = FakeLoader {
            rows: 3,
            shapeless: true,
            shape_conflict: Some("would conflict".into()),
            leftovers: vec!["db.t__changes__old".into()],
            ..Default::default()
        };
        *f.drift.borrow_mut() = Some(ChangelogDrift::Partition {
            existing: "`ts` by day".into(),
            declared: "`ts` by month".into(),
            bytes: None,
        });
        f.kinds.borrow_mut().insert("t".into(), ObjectKind::Table);
        f.counts.borrow_mut().insert("t".into(), 3);
        full_load(&f, Ownership::Own).unwrap();
        assert_eq!(
            *f.materialized.borrow(),
            ["t"],
            "no shape to compare, the overwrite proceeds"
        );
        let f = FakeLoader {
            rows: 3,
            shapeless: true,
            ..Default::default()
        };
        *f.drift.borrow_mut() = Some(ChangelogDrift::Cluster {
            existing: vec!["id".into()],
            declared: vec!["v".into()],
        });
        f.kinds
            .borrow_mut()
            .insert("t__changes".into(), ObjectKind::Table);
        load_incremental(&f).unwrap();
        assert_eq!(
            calls(&f),
            ["append t"],
            "no recluster or rebuild without shape control"
        );
    }

    #[test]
    fn a_full_load_table_becomes_the_changelog_before_the_first_append() {
        let f = full_load_left(5);
        load_incremental(&f).unwrap();
        assert_eq!(calls(&f), ["adopt t", "append t"]);
        assert_eq!(*f.views.borrow(), ["t"]);
        assert_eq!(f.object_kind("t").unwrap(), ObjectKind::Absent);
        assert_eq!(f.object_kind("t__changes").unwrap(), ObjectKind::Table);
    }

    /// A whole-table load whose partition the append cannot re-shape is refused BEFORE the rename, so the table keeps its name and the operator's next command starts from an unchanged warehouse.
    #[test]
    fn a_partition_drift_is_refused_before_the_full_load_table_is_adopted() {
        let f = full_load_left(5);
        *f.drift.borrow_mut() = Some(ChangelogDrift::Partition {
            existing: "`ts` by day".into(),
            declared: "`ts` by month".into(),
            bytes: None,
        });
        let err = format!("{:#}", load_incremental(&f).unwrap_err());
        assert!(
            err.contains("nothing was changed") && err.contains("--rebuild-changelog"),
            "{err}"
        );
        assert!(
            calls(&f).is_empty(),
            "no rename, no append: {:?}",
            calls(&f)
        );
        assert_eq!(
            f.object_kind("t").unwrap(),
            ObjectKind::Table,
            "the table keeps its name"
        );
        assert_eq!(f.object_kind("t__changes").unwrap(), ObjectKind::Absent);

        let f = full_load_left(5);
        *f.drift.borrow_mut() = Some(ChangelogDrift::Partition {
            existing: "`ts` by day".into(),
            declared: "`ts` by month".into(),
            bytes: None,
        });
        load_incremental_with(&f, Ownership::Own, true).unwrap();
        assert_eq!(calls(&f), ["adopt t", "rebuild t", "append t"]);
    }

    #[test]
    fn a_table_rivet_did_not_load_is_not_taken_over() {
        let f = full_load_left(5);
        let err = format!(
            "{:#}",
            load_incremental_as(&f, Ownership::Foreign).unwrap_err()
        );
        assert!(
            err.contains("no record of a successful rivet load"),
            "{err}"
        );
        assert!(calls(&f).is_empty(), "nothing renamed or appended");
    }

    #[test]
    fn without_a_ledger_the_table_is_taken_over_on_its_shape() {
        let f = full_load_left(5);
        load_incremental_as(&f, Ownership::Unknown).unwrap();
        assert_eq!(calls(&f), ["adopt t", "append t"]);
    }

    /// A ledger that cannot ANSWER is not a ledger that is ABSENT.
    #[test]
    fn an_unreadable_ledger_refuses_where_an_absent_one_proceeds() {
        let f = full_load_left(5);
        let err = load_incremental_as(&f, Ownership::Unreadable)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("NOT the stateless case"),
            "the refusal must distinguish the two empty answers, or it reads as the \
             stateless note it replaced: {err}"
        );
        assert!(
            calls(&f).is_empty(),
            "and it must stop BEFORE the warehouse is touched: {:?}",
            calls(&f)
        );

        assert!(
            full_load(&full_load_left(5), Ownership::Unreadable).is_err(),
            "a full load overwrites; an unreadable ledger must not license that"
        );
    }

    fn full_load(f: &FakeLoader, ownership: Ownership) -> Result<LoadReport> {
        run_load(
            f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            Some(3),
            None,
            ownership,
        )
    }

    #[test]
    fn a_full_load_overwrites_its_own_table_and_refuses_the_rest() {
        let fresh = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        full_load(&fresh, Ownership::Foreign).unwrap();
        assert_eq!(
            *fresh.materialized.borrow(),
            ["t"],
            "an absent table is created"
        );

        full_load(&full_load_left(5), Ownership::Own).unwrap();
        full_load(&full_load_left(5), Ownership::Unknown).unwrap();

        let reshaped = FakeLoader {
            shape_conflict: Some("it is clustered on `v`, the config clusters on `id`".into()),
            ..full_load_left(5)
        };
        let err = format!("{:#}", full_load(&reshaped, Ownership::Own).unwrap_err());
        assert!(err.contains("clustered on `v`"), "{err}");
        assert!(reshaped.materialized.borrow().is_empty());

        let foreign = full_load_left(5);
        let err = format!("{:#}", full_load(&foreign, Ownership::Foreign).unwrap_err());
        assert!(
            err.contains("no record of a successful rivet load"),
            "{err}"
        );
        assert!(foreign.materialized.borrow().is_empty());

        let viewed = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        viewed
            .kinds
            .borrow_mut()
            .insert("t".into(), ObjectKind::View);
        let err = format!("{:#}", full_load(&viewed, Ownership::Own).unwrap_err());
        assert!(err.contains("it is a view over `db.t__changes`"), "{err}");
        assert!(viewed.materialized.borrow().is_empty());
    }

    #[test]
    fn a_full_load_table_is_adopted_on_the_cdc_path_too() {
        let f = full_load_left(5);
        run_load_cdc(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".to_string()],
            cdc::SourceEngine::MySql,
            Some(3),
            None,
            Ownership::Own,
            false,
        )
        .unwrap();
        assert_eq!(calls(&f), ["adopt t", "append t"]);
    }

    /// The table to adopt is compared with the export's own columns.
    #[test]
    fn an_adopted_table_is_compared_by_the_exports_columns_without_the_meta_ones() {
        let f = full_load_left(5);
        let mut specs = spec(TargetStatus::Ok);
        specs.extend(cdc::meta_column_specs(cdc::Warehouse::BigQuery));
        assert!(adoptable(&f, "t", &specs, Ownership::Own).unwrap());
        assert_eq!(*f.overlap_asked.borrow(), ["id"]);
    }

    /// A target table name is spliced into DDL: each dotted part must be a plain identifier.
    #[test]
    fn a_target_table_name_that_is_not_a_plain_identifier_is_refused() {
        let specs = spec(TargetStatus::Ok);
        for table in ["t", "orders_2026", "ds.orders", "_t"] {
            validate_specs(table, &specs).unwrap_or_else(|e| panic!("{table}: {e:#}"));
        }
        for table in [
            "",
            "t; DROP TABLE x",
            "ds.or`ders",
            "a b",
            "ds..t",
            ".t",
            "1t",
            "t-1",
            "t'--",
        ] {
            let err = validate_specs(table, &specs).expect_err(table).to_string();
            assert!(
                err.contains("not a plain (optionally dotted) SQL identifier"),
                "{table:?}: {err}"
            );
        }
    }

    /// The loader takes the plan's clustering when it names columns or was written, even as an empty list.
    #[test]
    fn the_bigquery_loader_takes_the_clustering_the_plan_states() {
        use plan::Clustering::{Auto, Written};
        let taken = |c: plan::Clustering| {
            let built = build_bigquery_loader("p", "d", None, &c, "run").clustering;
            (built.columns().to_vec(), built.is_written())
        };
        let own = BigQueryLoader::new("p", "d").clustering;
        assert_eq!(
            taken(Auto(vec![])),
            (own.columns().to_vec(), own.is_written())
        );
        assert_eq!(
            taken(Auto(vec!["a".into()])),
            (vec!["a".to_string()], false)
        );
        assert_eq!(taken(Written(vec![])), (vec![], true));
        assert_eq!(
            taken(Written(vec!["a".into()])),
            (vec!["a".to_string()], true)
        );
    }

    #[test]
    fn a_full_load_table_with_other_columns_is_refused_untouched() {
        let f = FakeLoader {
            overlap: Some((3, 1)),
            ..full_load_left(5)
        };
        let err = format!("{:#}", load_incremental(&f).unwrap_err());
        assert!(
            err.contains("baseline") && err.contains("3 column"),
            "{err}"
        );
        assert!(calls(&f).is_empty(), "nothing renamed or appended");
    }

    #[test]
    fn a_table_beside_an_existing_changelog_is_refused_untouched() {
        for (changes_rows, prior) in [(5, false), (9, false), (5, true)] {
            let f = FakeLoader {
                prior_changes: prior,
                ..full_load_left(5)
            };
            f.kinds
                .borrow_mut()
                .insert("t__changes".into(), ObjectKind::Table);
            f.counts
                .borrow_mut()
                .insert("t__changes".into(), changes_rows);
            let err = format!("{:#}", load_incremental(&f).unwrap_err());
            assert!(err.contains("already exists"), "{err}");
            assert!(
                calls(&f).is_empty(),
                "{changes_rows}/{prior}: nothing touched"
            );
        }
    }

    /// A warehouse that never compacts has no base to flag rows in: the default refuses as a bug.
    #[test]
    fn a_rebaseline_flag_on_a_warehouse_that_never_compacts_is_an_internal_stop() {
        struct Plain(FakeLoader);
        impl TargetLoader for Plain {
            fn fqtn(&self, t: &str) -> String {
                self.0.fqtn(t)
            }
            fn changes_has_prior_changes(&self, t: &str) -> Result<bool> {
                self.0.changes_has_prior_changes(t)
            }
            fn object_kind(&self, t: &str) -> Result<ObjectKind> {
                self.0.object_kind(t)
            }
            fn column_overlap(&self, t: &str, n: &[&str]) -> Result<(u64, u64)> {
                self.0.column_overlap(t, n)
            }
            fn row_count(&self, t: &str) -> Result<u64> {
                self.0.row_count(t)
            }
            fn adopt_as_changelog(&self, t: &str) -> Result<()> {
                self.0.adopt_as_changelog(t)
            }
            fn materialize(
                &self,
                t: &str,
                s: &[TargetColumnSpec],
                u: &[String],
                e: Option<u64>,
            ) -> Result<u64> {
                self.0.materialize(t, s, u, e)
            }
            fn append_changelog(
                &self,
                t: &str,
                s: &[TargetColumnSpec],
                u: &[String],
                p: &[String],
            ) -> Result<u64> {
                self.0.append_changelog(t, s, u, p)
            }
            fn warehouse(&self) -> cdc::Warehouse {
                cdc::Warehouse::ClickHouse
            }
            fn create_view(&self, t: &str, sql: &str) -> Result<()> {
                self.0.create_view(t, sql)
            }
        }
        let err = Plain(fake_loader(0))
            .flag_absent_from_buffer("t", &spec_ok(), &["id".to_string()])
            .unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_INTERNAL_LOAD_INVARIANT"),
            "{err:#}"
        );
    }

    #[test]
    fn a_rename_that_loses_rows_is_reported() {
        struct ShortCopy(FakeLoader);
        impl TargetLoader for ShortCopy {
            fn fqtn(&self, t: &str) -> String {
                self.0.fqtn(t)
            }
            fn changes_has_prior_changes(&self, t: &str) -> Result<bool> {
                self.0.changes_has_prior_changes(t)
            }
            fn object_kind(&self, t: &str) -> Result<ObjectKind> {
                self.0.object_kind(t)
            }
            fn column_overlap(&self, t: &str, n: &[&str]) -> Result<(u64, u64)> {
                self.0.column_overlap(t, n)
            }
            fn row_count(&self, t: &str) -> Result<u64> {
                Ok(self.0.row_count(t)? - u64::from(t.ends_with("__changes")))
            }
            fn adopt_as_changelog(&self, t: &str) -> Result<()> {
                self.0.adopt_as_changelog(t)
            }
            fn materialize(
                &self,
                t: &str,
                s: &[TargetColumnSpec],
                u: &[String],
                n: Option<u64>,
            ) -> Result<u64> {
                self.0.materialize(t, s, u, n)
            }
            fn append_changelog(
                &self,
                t: &str,
                s: &[TargetColumnSpec],
                u: &[String],
                p: &[String],
            ) -> Result<u64> {
                self.0.append_changelog(t, s, u, p)
            }
            fn warehouse(&self) -> cdc::Warehouse {
                self.0.warehouse()
            }
            fn create_view(&self, t: &str, v: &str) -> Result<()> {
                self.0.create_view(t, v)
            }
        }
        let f = ShortCopy(full_load_left(5));
        let e = adopt_full_load_table(&f, "t", &spec(TargetStatus::Ok), Ownership::Own, false)
            .unwrap_err();
        assert_eq!(
            (
                crate::error::error_code(&e),
                crate::error::classify_exit(&e)
            ),
            (Some("RIVET_LOAD_COPY_COUNT_MISMATCH"), 3)
        );
        let err = format!("{e:#}");
        assert!(err.contains("before the rename"), "{err}");
        assert_eq!(
            calls(&f.0),
            ["adopt t"],
            "nothing is appended after a short rename"
        );
    }

    #[test]
    fn a_view_or_an_absent_name_is_not_adopted() {
        for kind in [ObjectKind::View, ObjectKind::Absent, ObjectKind::Other] {
            let f = FakeLoader {
                rows: 3,
                ..Default::default()
            };
            f.kinds.borrow_mut().insert("t".into(), kind);
            load_incremental(&f).unwrap();
            assert_eq!(calls(&f), ["append t"], "{kind:?}");
        }
    }

    /// What may stand at an append's two names: `(label, kind of <table>, kind of the log)`.
    fn append_targets() -> Vec<(&'static str, ObjectKind, ObjectKind)> {
        use ObjectKind::{Absent, Other, Table, View};
        vec![
            ("view", View, Absent),
            ("view + log", View, Table),
            ("log only", Absent, Table),
            ("other object", Other, Absent),
        ]
    }

    /// The two append drivers over a fake holding `at_table` and `at_log`, in `dialect`.
    fn appends_over(
        dialect: cdc::Warehouse,
        at_table: ObjectKind,
        at_log: ObjectKind,
        ownership: Ownership,
    ) -> Vec<(&'static str, FakeLoader, Result<CdcLoadReport>)> {
        let fake = || {
            FakeLoader {
                rows: 3,
                ..Default::default()
            }
            .speaking(dialect)
            .with_kind("t", at_table)
            .with_kind("t__changes", at_log)
            .with_rows("t__changes", 7)
        };
        let (inc, cdc) = (fake(), fake());
        let inc_out = load_incremental_as(&inc, ownership);
        let cdc_out = run_load_cdc(
            &cdc,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".to_string()],
            cdc::SourceEngine::MySql,
            Some(3),
            None,
            ownership,
            false,
        );
        vec![("incremental", inc, inc_out), ("cdc", cdc, cdc_out)]
    }

    const DIALECTS: [cdc::Warehouse; 3] = [
        cdc::Warehouse::BigQuery,
        cdc::Warehouse::Snowflake,
        cdc::Warehouse::ClickHouse,
    ];

    /// An append never writes a view, a log or another object this ledger has no record of.
    #[test]
    fn an_append_onto_a_name_the_ledger_has_no_record_of_is_refused_untouched() {
        let mut wrote = Vec::new();
        for dialect in DIALECTS {
            for ownership in [Ownership::Foreign, Ownership::Unreadable] {
                for (label, at_table, at_log) in append_targets() {
                    for (driver, f, out) in appends_over(dialect, at_table, at_log, ownership) {
                        let typed = out.as_ref().err().is_some_and(|e| e.is::<Refused>());
                        let writes = f.writes().borrow().clone();
                        if !(typed && writes.is_empty()) {
                            wrote.push((dialect, ownership, driver, label, writes));
                        }
                    }
                }
            }
        }
        assert!(
            wrote.is_empty(),
            "(dialect, ownership, driver, what stands at the target, warehouse writes): {wrote:?}"
        );
    }

    /// The same targets under a ledger that vouches for them, or under none, load as before.
    #[test]
    fn an_append_onto_its_own_names_or_free_ones_is_unchanged() {
        let landed = vec!["append t".to_string(), "view t".to_string()];
        for dialect in DIALECTS {
            for ownership in [Ownership::Own, Ownership::Unknown] {
                for (label, at_table, at_log) in append_targets() {
                    for (driver, f, out) in appends_over(dialect, at_table, at_log, ownership) {
                        out.unwrap_or_else(|e| panic!("{driver} {label} {ownership:?}: {e:#}"));
                        assert_eq!(*f.writes().borrow(), landed, "{driver} {label}");
                    }
                }
            }
            for ownership in [Ownership::Foreign, Ownership::Unreadable] {
                for (driver, f, out) in
                    appends_over(dialect, ObjectKind::Absent, ObjectKind::Absent, ownership)
                {
                    out.unwrap_or_else(|e| panic!("{driver} free names {ownership:?}: {e:#}"));
                    assert_eq!(*f.writes().borrow(), landed, "{driver} free names");
                }
            }
        }
    }

    /// The question's own answers: who is asked, which names, and the words of each refusal.
    #[test]
    fn the_pre_write_question_names_the_object_the_verb_and_the_way_out() {
        let holding = |names: &[&str]| {
            names.iter().fold(FakeLoader::default(), |f, name| {
                f.with_kind(name, ObjectKind::View)
            })
        };
        let said = |names: &[&str], appends, ownership| {
            ensure_target_own(&holding(names), "t", appends, ownership)
                .map_err(|e| (crate::error::classify_exit(&e), format!("{e:#}")))
        };
        let foreign = |verb: &str, name: &str| {
            Err((
                5,
                format!(
                    "refusing to {verb} `db.{name}`: it exists, and this state DB's load ledger \
                     has no record of a successful rivet load into it — it may hold someone else's \
                     data, or what a first rivet load that never completed left behind (such a \
                     load consumed no run, so the next load delivers its rows again). Drop or \
                     rename it, or load into another table"
                ),
            ))
        };
        assert_eq!(
            said(&["t"], true, Ownership::Foreign),
            foreign("replace", "t")
        );
        assert_eq!(
            said(&["t__changes"], true, Ownership::Foreign),
            foreign("append to", "t__changes")
        );
        assert_eq!(
            said(&["t"], false, Ownership::Foreign),
            foreign("overwrite", "t")
        );
        assert_eq!(
            said(&["t__changes"], false, Ownership::Foreign),
            Ok(()),
            "a whole-table load does not write the log"
        );
        assert_eq!(said(&[], true, Ownership::Foreign), Ok(()), "free names");
        let (exit, unreadable) = said(&["t__changes"], true, Ownership::Unreadable).unwrap_err();
        assert_eq!(
            exit, 1,
            "an unanswering ledger is the environment's failure"
        );
        assert!(
            unreadable.starts_with(
                "refusing to append to `db.t__changes`: it exists, and the load ledger could \
                 not be read to confirm rivet loaded it."
            ),
            "{unreadable}"
        );
        for vouched in [Ownership::Own, Ownership::Unknown] {
            ensure_target_own(&FakeLoader::probe_fails("503"), "t", true, vouched)
                .expect("a ledger that vouches, or none at all, costs no warehouse probe");
        }
        assert!(
            ensure_target_own(
                &FakeLoader::probe_fails("503"),
                "t",
                true,
                Ownership::Foreign
            )
            .is_err(),
            "a probe that will not answer is not a free name"
        );
    }

    /// The buffer append asks the same question.
    #[test]
    fn a_buffer_append_onto_a_base_or_buffer_the_ledger_has_no_record_of_is_refused() {
        let buffer = |f: &FakeLoader, ownership| {
            run_load_buffer(
                f,
                "t",
                &spec(TargetStatus::Ok),
                &uris(),
                &["id".into()],
                Some(3),
                None,
                ownership,
                "CDC",
            )
        };
        let fake = |name: &str| {
            FakeLoader {
                rows: 3,
                ..Default::default()
            }
            .with_kind(name, ObjectKind::Table)
        };
        for ownership in [Ownership::Foreign, Ownership::Unreadable] {
            for name in ["t", "t__changes"] {
                let f = fake(name);
                let err = buffer(&f, ownership).unwrap_err();
                assert!(err.is::<Refused>(), "{name} {ownership:?}: {err:#}");
                assert!(
                    format!("{err:#}").contains(&format!("`db.{name}`: it exists")),
                    "{err:#}"
                );
                assert!(f.writes().borrow().is_empty(), "{name} {ownership:?}");
            }
        }
        for ownership in [Ownership::Own, Ownership::Unknown] {
            for name in ["t", "t__changes"] {
                let f = fake(name);
                buffer(&f, ownership).unwrap();
                assert_eq!(*f.writes().borrow(), ["append t"], "{name} {ownership:?}");
            }
        }
        let free = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        buffer(&free, Ownership::Foreign).unwrap();
        assert_eq!(*free.writes().borrow(), ["append t"], "free names");
    }

    /// A base replaced while its buffer still holds rows is refused by name.
    #[test]
    fn a_whole_table_pass_over_a_buffered_base_is_refused_until_the_buffer_is_dealt_with() {
        let first_cycle = FakeLoader::default();
        refuse_stale_buffer(&first_cycle, "t", true).unwrap();

        let compacted = FakeLoader {
            kinds: RefCell::new([("t__changes".to_string(), ObjectKind::Table)].into()),
            ..Default::default()
        };
        refuse_stale_buffer(&compacted, "t", true).unwrap();

        let buffered = FakeLoader {
            kinds: RefCell::new([("t__changes".to_string(), ObjectKind::Table)].into()),
            counts: RefCell::new([("t__changes".to_string(), 7)].into()),
            ..Default::default()
        };
        refuse_stale_buffer(&buffered, "t", false)
            .expect("a changelog + view layout has no base to replace");
        let stop = refuse_stale_buffer(&buffered, "t", true)
            .expect_err("a buffered base refuses the pass");
        assert!(stop.is::<Refused>(), "the stop is typed where it is raised");
        assert!(
            refuse_stale_buffer(&FakeLoader::probe_fails("503"), "t", true)
                .unwrap_err()
                .is::<Refused>(),
            "a probe that will not answer stops before the write too"
        );
        let why = format!("{stop:#}");
        assert!(
            why.contains("`db.t__changes` still holds 7 change row(s) from BEFORE it")
                && why.contains("run `rivet compact` first")
                && why.contains("drop `db.t__changes`")
                && why.contains("nothing was consumed"),
            "{why}"
        );
    }

    #[test]
    fn object_kind_probe_codes_decode_and_unknown_codes_fail() {
        assert_eq!(ObjectKind::from_probe(0).unwrap(), ObjectKind::Absent);
        assert_eq!(ObjectKind::from_probe(1).unwrap(), ObjectKind::Table);
        assert_eq!(ObjectKind::from_probe(2).unwrap(), ObjectKind::View);
        assert_eq!(ObjectKind::from_probe(4).unwrap(), ObjectKind::Other);
        assert!(ObjectKind::from_probe(3).is_err());
    }

    /// An fs-backed [`GcsStore`] seeded with one object under the bucket-relative `rel`.
    fn fs_store_with_prefix(dir: &tempfile::TempDir, rel: &str) -> GcsStore {
        let obj = dir.path().join(rel).join("x.parquet");
        std::fs::create_dir_all(obj.parent().unwrap()).unwrap();
        std::fs::write(obj, b"x").unwrap();
        GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap()
    }

    /// Whether the fs store still holds an object under bucket-relative `rel`.
    fn prefix_populated(store: &GcsStore, rel: &str) -> bool {
        !store.list_files(rel).unwrap().is_empty()
    }

    #[test]
    fn gc_orphans_refuses_the_bucket_root_and_spares_siblings() {
        let dir = tempfile::tempdir().unwrap();
        for rel in ["exportA/part.parquet", "innocent-neighbour/keep.parquet"] {
            let obj = dir.path().join(rel);
            std::fs::create_dir_all(obj.parent().unwrap()).unwrap();
            std::fs::write(obj, b"x").unwrap();
        }
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();

        assert!(
            reconcile::gc_orphans(&store, "gs://bucket/", &[], false, &Default::default()).is_err(),
            "gc_orphans must REFUSE a bucket-root prefix, not list+delete the whole bucket"
        );
        assert!(prefix_populated(&store, "exportA"), "exportA must survive");
        assert!(
            prefix_populated(&store, "innocent-neighbour"),
            "an unrelated neighbour export must survive the refused root cleanup"
        );
    }

    /// A committed run `run` whose one part is `part`.
    pub(crate) fn run_manifest(run: &str, part: &str) -> crate::manifest::RunManifest {
        use crate::manifest::*;
        RunManifest {
            manifest_version: MANIFEST_VERSION,
            run_id: run.into(),
            export_name: "orders".into(),
            export_family: "orders".into(),
            mode: "cdc".into(),
            started_at: "2026-08-21T00:00:00Z".into(),
            finished_at: "2026-08-21T00:01:00Z".into(),
            status: ManifestStatus::Success,
            source: ManifestSource {
                engine: "postgres".into(),
                schema: Some("public".into()),
                table: Some("orders".into()),
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "gcs".into(),
                uri: "gs://b/base".into(),
            },
            format: "parquet".into(),
            compression: "zstd".into(),
            schema_fingerprint: "xxh3:0123456789abcdef".into(),
            row_count: 1,
            part_count: 1,
            parts: vec![ManifestPart {
                part_id: 0,
                path: part.into(),
                rows: 1,
                size_bytes: 1,
                content_fingerprint: "xxh3:0123456789abcdef".into(),
                content_md5: String::new(),
                status: PartStatus::Committed,
            }],
            column_checksums: None,
            checksum_render: None,
            checksum_key_column: None,
            nulled_cells: None,
            row_hash: None,
            split_window: None,
        }
    }

    /// The one-column spec, for a driver-level test in a sibling module.
    pub(crate) fn spec_ok() -> Vec<TargetColumnSpec> {
        spec(TargetStatus::Ok)
    }

    fn spec(status: TargetStatus) -> Vec<TargetColumnSpec> {
        vec![TargetColumnSpec {
            column_name: "id".into(),
            target_type: crate::types::target::BqType::Int64.into(),
            autoload_type: crate::types::target::BqType::Int64.into(),
            status,
            note: None,
            cast_sql: None,
        }]
    }
    fn uris() -> Vec<String> {
        vec!["gs://b/p/x.parquet".into()]
    }
    /// The cleanup prefix the driver receives (a `gs://bucket/…` URI) and its bucket-relative form the fs store is keyed by.
    const REL: &str = "p";

    /// Make `run` the directory's committed run at `REL`, the way an extract's commit leaves it.
    fn commit_canonical(store: &GcsStore, run: &str) {
        let bytes = serde_json::to_vec(&run_manifest(run, "x.parquet")).unwrap();
        store
            .put(
                &format!("{REL}/{}", crate::manifest::MANIFEST_FILENAME),
                &bytes,
            )
            .unwrap();
        store
            .put(
                &format!("{REL}/{}", crate::manifest::SUCCESS_FILENAME),
                crate::manifest::success_marker_body(&bytes).as_bytes(),
            )
            .unwrap();
    }

    /// A pointer another run takes over while a driver's warehouse jobs run survives that driver's cleanup, whichever driver it is.
    #[test]
    fn every_driver_leaves_a_canonical_pointer_that_changed_hands_during_the_jobs() {
        type Driver = Box<dyn Fn(&FakeLoader, &Cleanup, &GcsStore)>;
        let runs: [(&str, Driver); 4] = [
            (
                "full",
                Box::new(|f, c, s| {
                    run_load(
                        f,
                        "t",
                        &spec(TargetStatus::Ok),
                        &uris(),
                        Some(10),
                        Some((s, c)),
                        Ownership::Own,
                    )
                    .unwrap();
                }),
            ),
            (
                "cdc",
                Box::new(|f, c, s| {
                    run_load_cdc(
                        f,
                        "t",
                        &spec(TargetStatus::Ok),
                        &uris(),
                        &["id".into()],
                        cdc::SourceEngine::MySql,
                        Some(10),
                        Some((s, c)),
                        Ownership::Own,
                        false,
                    )
                    .unwrap();
                }),
            ),
            (
                "incremental",
                Box::new(|f, c, s| {
                    run_load_incremental(
                        f,
                        "t",
                        &spec(TargetStatus::Ok),
                        &uris(),
                        &["id".into()],
                        "id",
                        Some(10),
                        Some((s, c)),
                        Ownership::Own,
                        false,
                    )
                    .unwrap();
                }),
            ),
            (
                "buffer",
                Box::new(|f, c, s| {
                    run_load_buffer(
                        f,
                        "t",
                        &spec(TargetStatus::Ok),
                        &uris(),
                        &["id".into()],
                        Some(10),
                        Some((s, c)),
                        Ownership::Own,
                        "buffer",
                    )
                    .unwrap();
                }),
            ),
        ];
        for (driver, run) in runs {
            let dir = tempfile::tempdir().unwrap();
            let store = fs_store_with_prefix(&dir, REL);
            commit_canonical(&store, "r1");
            let racing = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
            let cleanup = staging::cleanup_keys(
                &[(
                    format!("{REL}/manifest-r1.json"),
                    run_manifest("r1", "x.parquet"),
                )],
                &Default::default(),
                |_| Some("r1".into()),
            );
            let fired = std::rc::Rc::new(std::cell::Cell::new(false));
            let seen = fired.clone();
            let f = FakeLoader {
                rows: 10,
                ..Default::default()
            }
            .writing(move |_| {
                seen.set(true);
                commit_canonical(&racing, "r2");
            });
            run(&f, &cleanup, &store);
            assert!(fired.get(), "{driver}: fixture is inert");
            assert!(
                store.read(&format!("{REL}/manifest.json")).is_ok_and(|b| {
                    serde_json::from_slice::<crate::manifest::RunManifest>(&b)
                        .is_ok_and(|m| m.run_id == "r2")
                }),
                "{driver}: r2's canonical manifest.json survives r1's cleanup"
            );
            assert!(
                store.read(&format!("{REL}/_SUCCESS")).is_ok(),
                "{driver}: r2's _SUCCESS survives r1's cleanup"
            );
        }
    }

    /// Runs that declare rows but whose files are gone must never empty the table.
    #[test]
    fn missing_files_for_declared_rows_refuse_before_any_write() {
        for expected in [Some(50), None] {
            let f = FakeLoader::default();
            let err = run_load(
                &f,
                "t",
                &spec(TargetStatus::Ok),
                &[],
                expected,
                None,
                Ownership::Own,
            )
            .unwrap_err()
            .to_string();
            assert!(
                err.contains("refusing rather than emptying the table"),
                "{err}"
            );
            assert!(f.materialized.borrow().is_empty(), "nothing may be written");
        }
    }

    /// A full load whose newest run exported nothing hands the loader an empty file list, and the count gate still holds the table to the run's own total.
    #[test]
    fn an_empty_file_list_reaches_the_loader_and_the_count_gate_still_applies() {
        let empty = FakeLoader::default();
        run_load(
            &empty,
            "t",
            &spec(TargetStatus::Ok),
            &[],
            Some(0),
            None,
            Ownership::Own,
        )
        .expect("an empty newest run empties the table");
        assert_eq!(*empty.materialized.borrow(), ["t"]);
        let stale = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        assert!(
            run_load(
                &stale,
                "t",
                &spec(TargetStatus::Ok),
                &[],
                Some(0),
                None,
                Ownership::Own
            )
            .is_err(),
            "a table left holding rows the run says are gone fails the gate"
        );
    }

    #[test]
    fn fail_spec_bails_before_materialize() {
        let f = FakeLoader::default();
        assert!(
            run_load(
                &f,
                "t",
                &spec(TargetStatus::Fail),
                &uris(),
                Some(10),
                None,
                Ownership::Own
            )
            .is_err()
        );
        assert!(f.materialized.borrow().is_empty());
    }

    #[test]
    fn count_mismatch_bails_without_cleanup() {
        let f = FakeLoader {
            rows: 7,
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store_with_prefix(&dir, REL);
        let err = run_load(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            Some(10),
            Some((&store, &Cleanup::plain(vec![format!("{REL}/x.parquet")]))),
            Ownership::Own,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("count validation failed"), "{err}");
        assert!(
            prefix_populated(&store, REL),
            "cleanup must not run on a failed gate — the source prefix stays intact"
        );
    }

    #[test]
    fn match_with_prefix_cleans_once() {
        let f = FakeLoader {
            rows: 10,
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store_with_prefix(&dir, REL);
        let r = run_load(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            Some(10),
            Some((&store, &Cleanup::plain(vec![format!("{REL}/x.parquet")]))),
            Ownership::Own,
        )
        .unwrap();
        assert!(r.source_cleaned);
        assert!(
            !prefix_populated(&store, REL),
            "a passed gate drains the source prefix through the injected store"
        );
        assert_eq!(r.target_table, "db.t");
    }

    #[test]
    fn match_without_prefix_does_not_clean() {
        let f = FakeLoader {
            rows: 10,
            ..Default::default()
        };
        let r = run_load(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            Some(10),
            None,
            Ownership::Own,
        )
        .unwrap();
        assert!(!r.source_cleaned);
    }

    #[test]
    fn none_expected_skips_the_gate() {
        let f = FakeLoader {
            rows: 999,
            ..Default::default()
        };
        assert!(
            run_load(
                &f,
                "t",
                &spec(TargetStatus::Ok),
                &uris(),
                None,
                None,
                Ownership::Own
            )
            .is_ok()
        );
    }

    #[test]
    fn cdc_delta_mismatch_bails_without_view() {
        let f = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store_with_prefix(&dir, REL);
        let err = run_load_cdc(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".into()],
            cdc::SourceEngine::MySql,
            Some(5),
            Some((&store, &Cleanup::plain(vec![format!("{REL}/x.parquet")]))),
            Ownership::Own,
            false,
        )
        .unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_COUNT_MISMATCH")
        );
        let err = err.to_string();
        assert!(err.contains("CDC count validation failed"), "{err}");
        assert!(
            f.views.borrow().is_empty(),
            "view must not be built on a failed gate"
        );
        assert!(
            prefix_populated(&store, REL),
            "cleanup must not run on a failed gate"
        );
    }

    /// A count mismatch is an integrity failure on every load path, whatever the table is called.
    #[test]
    fn a_buffer_count_mismatch_exits_as_integrity_even_on_a_table_named_like_a_network_error() {
        let f = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        let err = run_load_buffer(
            &f,
            "dns_log",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".into()],
            Some(5),
            None,
            Ownership::Own,
            "incremental",
        )
        .unwrap_err();
        assert_eq!(
            crate::error::classify_exit(&err),
            3,
            "an uncoded mismatch read `dns` in the table name as a network error and exited 2 \
             (retry): {err:#}"
        );
        assert!(format!("{err:#}").contains("incremental count validation failed"));
    }

    /// The buffer append has the same count gate as the changelog append.
    #[test]
    fn buffer_delta_mismatch_bails_and_an_exact_delta_reports() {
        let f = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store_with_prefix(&dir, REL);
        let err = run_load_buffer(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".into()],
            Some(5),
            Some((&store, &Cleanup::plain(vec![format!("{REL}/x.parquet")]))),
            Ownership::Own,
            "CDC",
        )
        .unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_COUNT_MISMATCH")
        );
        let err = err.to_string();
        assert!(err.contains("CDC count validation failed"), "{err}");
        assert!(
            prefix_populated(&store, REL),
            "cleanup must not run on a failed gate"
        );

        let ok = run_load_buffer(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".into()],
            Some(3),
            None,
            Ownership::Own,
            "CDC",
        )
        .expect("an exact delta passes the gate");
        assert_eq!(ok.rows_appended, 3);
        assert!(
            f.views.borrow().is_empty(),
            "the buffer layout builds no view"
        );
    }

    #[test]
    fn cdc_match_builds_view_then_cleans() {
        let f = FakeLoader {
            rows: 5,
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store_with_prefix(&dir, REL);
        let r = run_load_cdc(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".into()],
            cdc::SourceEngine::MySql,
            Some(5),
            Some((&store, &Cleanup::plain(vec![format!("{REL}/x.parquet")]))),
            Ownership::Own,
            false,
        )
        .unwrap();
        assert_eq!(r.rows_appended, 5);
        assert_eq!(*f.views.borrow(), vec!["t".to_string()]);
        assert!(
            !prefix_populated(&store, REL),
            "a passed CDC gate drains the source prefix after the view is built"
        );
        assert_eq!(r.changes_table, "db.t__changes");
    }

    #[test]
    fn build_bigquery_loader_wires_partition_and_cluster_keys() {
        let daily = plan::TablePartition {
            key: plan::PartitionKey::Time {
                column: Some("ts".into()),
                granularity: plan::Granularity::Day,
            },
            expr: "TIMESTAMP_TRUNC(ts, DAY)".into(),
            expiration_days: None,
            require_filter: false,
        };
        let written = plan::Clustering::Written(vec!["customer_id".into(), "region".into()]);
        let l = build_bigquery_loader("proj", "ds", Some(&daily), &written, "run-1");
        assert_eq!(l.cluster_by(), ["customer_id", "region"]);
        assert!(l.clustering.is_written());
        assert_eq!(l.partition.as_ref(), Some(&daily));

        let auto = plan::Clustering::Auto(vec![]);
        let bare = build_bigquery_loader("proj", "ds", None, &auto, "run-1");
        assert!(bare.cluster_by().is_empty());
        assert!(!bare.clustering.is_written());
        assert!(bare.partition.is_none());
    }

    #[test]
    fn split_object_uri_parses_bucket_and_bucket_relative_key() {
        assert_eq!(split_object_uri("gs://b/p").unwrap(), ("b", "p"));
        assert_eq!(
            split_object_uri("gs://bucket/a/b/c.parquet").unwrap(),
            ("bucket", "a/b/c.parquet"),
            "only the FIRST '/' splits bucket from key; the rest is the key"
        );
        assert_eq!(
            split_object_uri("s3://b/p").unwrap(),
            ("b", "p"),
            "an S3 part"
        );
        assert_eq!(
            split_object_uri("az://c/p").unwrap(),
            ("c", "p"),
            "an Azure part"
        );
        assert!(
            split_object_uri("http://b/p").is_err(),
            "a scheme no store writes is rejected"
        );
        assert!(
            split_object_uri("gs://bucket-only").is_err(),
            "a bucket with no '/' has no (bucket, key) split"
        );
        for root in ["gs://bucket/", "gs://bucket//", "gs://bucket///"] {
            assert!(
                split_object_uri(root).is_err(),
                "bucket-root prefix {root:?} must be refused, not parsed to an empty (root) key"
            );
        }
        assert_eq!(
            split_object_uri("gs://b/exports/").unwrap(),
            ("b", "exports/")
        );
    }

    #[test]
    fn cdc_empty_pk_bails() {
        let f = FakeLoader::default();
        assert!(
            run_load_cdc(
                &f,
                "t",
                &spec(TargetStatus::Ok),
                &uris(),
                &[],
                cdc::SourceEngine::MySql,
                None,
                None,
                Ownership::Own,
                false,
            )
            .is_err()
        );
        assert!(f.appended.borrow().is_empty());
    }

    #[test]
    fn a_uri_with_a_quote_backslash_or_control_char_bails_before_the_driver_runs() {
        for bad in [
            "gs://b/p/x'; drop table t --.parquet",
            "gs://b/p/x\\.parquet",
            "gs://b/p/x\n.parquet",
        ] {
            let f = FakeLoader {
                rows: 1,
                ..Default::default()
            };
            let uris = vec![bad.to_string()];
            assert!(
                run_load(
                    &f,
                    "t",
                    &spec(TargetStatus::Ok),
                    &uris,
                    Some(1),
                    None,
                    Ownership::Own
                )
                .is_err(),
                "run_load must reject the injection URI {bad:?}"
            );
            assert!(
                f.materialized.borrow().is_empty(),
                "the driver must not be reached for {bad:?}"
            );
            assert!(
                run_load_cdc(
                    &f,
                    "t",
                    &spec(TargetStatus::Ok),
                    &uris,
                    &["id".to_string()],
                    cdc::SourceEngine::MySql,
                    Some(1),
                    None,
                    Ownership::Own,
                    false,
                )
                .is_err(),
                "run_load_cdc must reject the injection URI {bad:?}"
            );
            assert!(
                f.appended.borrow().is_empty(),
                "the CDC driver must not be reached for {bad:?}"
            );
        }
        assert!(ensure_safe_load_uris(&uris()).is_ok());
    }

    #[test]
    fn incremental_cursor_not_in_specs_bails_before_append() {
        let f = FakeLoader::default();
        let err = run_load_incremental(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".to_string()],
            "updated_at",
            None,
            None,
            Ownership::Own,
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("updated_at") && err.contains("not one of the exported columns"),
            "{err}"
        );
        assert!(
            f.appended.borrow().is_empty(),
            "nothing appended before the bail"
        );
    }

    #[test]
    fn incremental_hostile_pk_is_refused_before_the_view_splice() {
        let f = FakeLoader::default();
        let err = run_load_incremental(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id) OR (1=1) --".to_string()],
            "id",
            None,
            None,
            Ownership::Own,
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("not a plain SQL identifier") && err.contains("PARTITION BY"),
            "incremental load must refuse a non-identifier PK before splicing it into the view; got: {err}"
        );
        assert!(
            f.appended.borrow().is_empty() && f.views.borrow().is_empty(),
            "must bail before appending or building the view"
        );
    }

    /// The code and exit class a failed driver call carries.
    fn coded<T: std::fmt::Debug>(r: Result<T>) -> (Option<&'static str>, i32) {
        let e = r.unwrap_err();
        (
            crate::error::error_code(&e),
            crate::error::classify_exit(&e),
        )
    }

    /// A Snowflake decimal(38,38) is refused by its code before any warehouse write.
    #[test]
    fn a_snowflake_decimal_past_scale_37_is_refused_before_any_write() {
        let rivet_type = crate::types::RivetType::Decimal {
            precision: 38,
            scale: 38,
        };
        let specs = vec![
            crate::types::target::ExportTarget::Snowflake.resolve_column(
                crate::types::target::TargetInput {
                    column_name: "c",
                    rivet_type: &rivet_type,
                    arrow_type: None,
                    fidelity: crate::types::derive_fidelity(&rivet_type),
                },
            ),
        ];
        let f = fake_loader(3);
        let err = run_load(&f, "t", &specs, &uris(), Some(3), None, Ownership::Own).unwrap_err();
        assert!(err.is::<Refused>(), "{err:#}");
        assert_eq!(
            (
                crate::error::error_code(&err),
                crate::error::classify_exit(&err)
            ),
            (Some("RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED"), 1)
        );
        assert!(f.materialized.borrow().is_empty());
    }

    /// Every stop of the whole-table driver before its write names its code, and stays a `Refused`.
    #[test]
    fn each_whole_table_stop_carries_its_code() {
        let full = |f: &FakeLoader, specs: &[TargetColumnSpec], uris: &[String]| {
            run_load(f, "t", specs, uris, Some(3), None, Ownership::Own)
        };
        let mut odd = spec(TargetStatus::Ok);
        odd[0].column_name = "a b".into();
        let cases: [(Result<LoadReport>, &str, i32); 6] = [
            (
                full(&fake_loader(3), &odd, &uris()),
                "RIVET_LOAD_IDENTIFIER_UNSAFE",
                1,
            ),
            (
                full(&fake_loader(3), &spec(TargetStatus::Fail), &uris()),
                "RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED",
                1,
            ),
            (
                full(&fake_loader(3), &[], &uris()),
                "RIVET_INTERNAL_LOAD_INVARIANT",
                6,
            ),
            (
                full(&fake_loader(3), &spec(TargetStatus::Ok), &[]),
                "RIVET_LOAD_RUN_NOT_LOADABLE",
                5,
            ),
            (
                full(
                    &fake_loader(3),
                    &spec(TargetStatus::Ok),
                    &["gs://b/p/x'.parquet".to_string()],
                ),
                "RIVET_LOAD_STAGING_OBJECT_UNSAFE",
                5,
            ),
            (
                full(
                    &fake_loader(3).with_kind("t", ObjectKind::View),
                    &spec(TargetStatus::Ok),
                    &uris(),
                ),
                "RIVET_LOAD_TARGET_OBJECT_CONFLICT",
                5,
            ),
        ];
        for (r, code, exit) in cases {
            let e = r.unwrap_err();
            assert!(e.is::<Refused>(), "{code}: a stop before the write: {e:#}");
            assert_eq!(
                (
                    crate::error::error_code(&e),
                    crate::error::classify_exit(&e)
                ),
                (Some(code), exit),
                "{e:#}"
            );
        }
    }

    /// Every stop of the append drivers before their write names its code.
    #[test]
    fn each_append_stop_carries_its_code() {
        let cdc = |f: &FakeLoader, pk: &[String]| {
            run_load_cdc(
                f,
                "t",
                &spec(TargetStatus::Ok),
                &uris(),
                pk,
                cdc::SourceEngine::Postgres,
                Some(3),
                None,
                Ownership::Own,
                false,
            )
        };
        assert_eq!(
            coded(cdc(&fake_loader(3), &[])),
            (Some("RIVET_LOAD_PRIMARY_KEY_MISSING"), 1)
        );
        assert_eq!(
            coded(cdc(&fake_loader(3), &["a b".to_string()])),
            (Some("RIVET_LOAD_IDENTIFIER_UNSAFE"), 1)
        );
        let inc = run_load_incremental(
            &fake_loader(3),
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            &["id".to_string()],
            "updated_at",
            Some(3),
            None,
            Ownership::Own,
            false,
        );
        assert_eq!(coded(inc), (Some("RIVET_LOAD_KEY_COLUMN_INVALID"), 1));
        let drifted = changelog_with(ChangelogDrift::Partition {
            existing: "`ts` by day".into(),
            declared: "`ts` by month".into(),
            bytes: None,
        });
        assert_eq!(
            coded(load_incremental(&drifted)),
            (Some("RIVET_LOAD_CHANGELOG_PARTITION_CHANGED"), 5)
        );
        let both = full_load_left(3).with_kind("t__changes", ObjectKind::Table);
        assert_eq!(
            coded(load_incremental(&both)),
            (Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT"), 5)
        );
    }

    /// The ownership and buffer checks every load asks before its first write name their codes.
    #[test]
    fn the_pre_write_ownership_and_buffer_checks_carry_their_codes() {
        let table = || fake_loader(3).with_kind("t", ObjectKind::Table);
        assert_eq!(
            coded(ensure_target_own(
                &table(),
                "t",
                false,
                Ownership::Unreadable
            )),
            (Some("RIVET_LOAD_LEDGER_UNREADABLE"), 1)
        );
        assert_eq!(
            coded(ensure_target_own(&table(), "t", false, Ownership::Foreign)),
            (Some("RIVET_LOAD_TARGET_NOT_RIVETS"), 5)
        );
        let buffered = fake_loader(3)
            .with_kind("t__changes", ObjectKind::Table)
            .with_rows("t__changes", 2);
        let e = refuse_stale_buffer(&buffered, "t", true).unwrap_err();
        assert!(e.is::<Refused>());
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_BUFFER_NOT_COMPACTED")
        );
        assert_eq!(crate::error::classify_exit(&e), 5);
    }

    fn probe_config(load: &str, second_credentials: Option<&str>) -> crate::config::Config {
        let second = second_credentials
            .map(|f| format!("      credentials_file: {f}\n"))
            .unwrap_or_default();
        crate::config::Config::from_yaml(&format!(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  \
             - name: a\n    table: a\n    mode: full\n    format: parquet\n    destination:\n      \
             type: gcs\n      bucket: b\n      prefix: a/\n  \
             - name: b\n    table: b\n    mode: full\n    format: parquet\n    destination:\n      \
             type: gcs\n      bucket: b\n      prefix: b/\n{second}{load}"
        ))
        .unwrap()
    }

    const BQ_LOAD: &str = "load:\n  target: bigquery\n  project: p\n  dataset: d\n";
    const SF_LOAD: &str = "load:\n  target: snowflake\n  account: a\n  user: u\n  \
                           private_key_path: /k.p8\n  warehouse: w\n  database: d\n  schema: s\n  \
                           storage_integration: si\n";
    const TEST_BUDGET: std::time::Duration = std::time::Duration::from_secs(10);

    const DATASET_BODY: &str = "{\"location\":\"US\"}";
    const ACCESS_DENIED_BODY: &str = "{\"error\":{\"code\":403,\"message\":\"Access Denied: Dataset p:d: \
         Permission bigquery.datasets.get denied\",\"errors\":[{\"reason\":\"accessDenied\"}]}}";
    const RATE_LIMITED_BODY: &str = "{\"error\":{\"code\":403,\"message\":\"slow down\",\"errors\":[{\"reason\":\"rateLimitExceeded\"}]}}";

    fn probed(cfg: &crate::config::Config, status: u16) -> (Result<()>, usize) {
        probed_with(cfg, status, DATASET_BODY)
    }

    fn probed_with(
        cfg: &crate::config::Config,
        status: u16,
        body: &'static str,
    ) -> (Result<()>, usize) {
        use bq_rest::stand::{Stand, json};
        let stand = Arc::new(Stand::start(move |_, _| json(status, body)));
        let api = Arc::clone(&stand);
        let ask: Arc<Ask> = Arc::new(move |_, _| {
            Ok(refused_bigquery_dataset(
                api.api().dataset_state("d")?,
                "p",
                "d",
            ))
        });
        let out = probe_with(cfg, &cfg.exports, TEST_BUDGET, ask);
        (out, stand.asked("/datasets/d"))
    }

    /// `probe_with` over an `ask` that counts its questions and answers `answer` to each.
    fn counted(
        cfg: &crate::config::Config,
        answer: impl Fn() -> Result<Option<Missing>> + Send + Sync + 'static,
    ) -> (Result<()>, usize) {
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = Arc::clone(&count);
        let ask: Arc<Ask> = Arc::new(move |_, _| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            answer()
        });
        let out = probe_with(cfg, &cfg.exports, TEST_BUDGET, ask);
        (out, count.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// A dataset the project does not hold is refused with the load's code and the pinned text.
    #[test]
    fn a_missing_bigquery_dataset_is_refused_by_check_with_the_loads_code() {
        let (out, asked) = probed(&probe_config(BQ_LOAD, None), 404);
        let e = out.unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_WAREHOUSE_REJECTED")
        );
        assert_eq!(
            e.to_string(),
            "BigQuery dataset `p:d` does not exist, so `rivet load` would fail its first job with \
             `Not found: Dataset`; rivet does not create datasets. Create it in the location of \
             the staging bucket (`bq mk -d p:d`), then re-run `rivet check`"
        );
        assert_eq!(asked, 1);
    }

    /// An existing dataset passes; an answer that cannot say (401, a 403 that is not `accessDenied`) is a warning, never a refusal.
    #[test]
    fn a_held_dataset_passes_and_an_answer_that_cannot_say_is_not_a_refusal() {
        for (status, body) in [
            (200, DATASET_BODY),
            (403, DATASET_BODY),
            (403, RATE_LIMITED_BODY),
            (401, DATASET_BODY),
        ] {
            let (out, asked) = probed_with(&probe_config(BQ_LOAD, None), status, body);
            assert!(out.is_ok(), "{status}: {out:?}");
            assert_eq!(asked, 1, "{status}");
        }
    }

    /// A dataset that exists and refuses the credential is refused with the code of the load's first request, and its remedy is a grant.
    #[test]
    fn a_bigquery_dataset_that_refuses_the_credential_is_refused_with_a_grant_remedy() {
        let (out, asked) = probed_with(&probe_config(BQ_LOAD, None), 403, ACCESS_DENIED_BODY);
        let e = out.unwrap_err();
        let loaded =
            bq_rest::stand::Stand::start(|_, _| bq_rest::stand::json(403, ACCESS_DENIED_BODY))
                .api()
                .table_metadata("d", "t")
                .unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            crate::error::error_code(&loaded),
            "check and the load's first request carry one code"
        );
        assert_eq!(
            crate::error::classify_exit(&e),
            crate::error::classify_exit(&loaded),
            "check and the load's first request exit in one class"
        );
        assert_eq!(
            e.to_string(),
            "BigQuery dataset `p:d` refuses this credential (`datasets.get` answered \
             `accessDenied`), so `rivet load` would be refused on its first request with `Access \
             Denied`; the dataset is not missing and `bq mk` is not the remedy. Grant the credential's \
             principal `roles/bigquery.dataEditor` on the dataset (it holds \
             `bigquery.datasets.get` and `bigquery.tables.create`) and `roles/bigquery.jobUser` \
             on the project, then re-run `rivet check`"
        );
        assert_eq!(asked, 1);
    }

    /// One question per distinct credential, not per export.
    #[test]
    fn the_dataset_is_asked_once_per_distinct_credential() {
        assert_eq!(probed(&probe_config(BQ_LOAD, None), 200).1, 1);
        assert_eq!(
            probed(&probe_config(BQ_LOAD, Some("/k.json")), 200).1,
            2,
            "a key file is another identity"
        );
    }

    /// A config with no `load:` block or a destination the warehouse cannot read asks nothing.
    #[test]
    fn a_config_without_a_readable_load_asks_the_warehouse_nothing() {
        let (out, asked) = counted(&probe_config("", None), || Ok(None));
        assert!(out.is_ok() && asked == 0, "{out:?} {asked}");
        let s3 = crate::config::Config::from_yaml(&format!(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  \
             - name: a\n    table: a\n    mode: full\n    format: parquet\n    destination:\n      \
             type: s3\n      bucket: b\n      prefix: a/\n{BQ_LOAD}"
        ))
        .unwrap();
        let (out, asked) = counted(&s3, || Ok(None));
        assert!(out.is_ok() && asked == 0, "{out:?} {asked}");
    }

    /// A Snowflake or ClickHouse warehouse is asked once however many exports load into it.
    #[test]
    fn a_snowflake_or_clickhouse_warehouse_is_asked_once() {
        let clickhouse = "load:\n  target: clickhouse\n  url: \"http://127.0.0.1:1\"\n  database: d\n  \
                          user: u\n  password_env: P\n";
        for load in [SF_LOAD, clickhouse] {
            let (out, asked) = counted(&probe_config(load, None), || Ok(None));
            assert!(out.is_ok() && asked == 1, "{load}: {out:?} {asked}");
        }
    }

    /// A Snowflake place the login cannot see is refused by the code and sentence `rivet load` stops with.
    #[test]
    fn a_snowflake_place_the_login_cannot_see_is_refused_by_check() {
        let cfg = probe_config(SF_LOAD, None);
        for (found, text) in [
            (
                snowflake::Place::NoDatabase,
                "Snowflake database `d` is not visible to this login: it does not exist or the role \
                 holds no privilege on it, so `rivet load` would fail its first statement; rivet \
                 does not create databases or schemas. If it does not exist, create it (`CREATE \
                 DATABASE d`); if it exists, grant the role usage on it; then re-run `rivet check`",
            ),
            (
                snowflake::Place::NoSchema,
                "Snowflake schema `d.s` is not visible to this login: it does not exist or the role \
                 holds no privilege on it, so `rivet load` would fail its first statement; rivet \
                 does not create databases or schemas. If it does not exist, create it (`CREATE \
                 SCHEMA d.s`); if it exists, grant the role usage on it; then re-run `rivet check`",
            ),
        ] {
            let (out, asked) = counted(&cfg, move || Ok(missing_snowflake_place(found, "d", "s")));
            let e = out.unwrap_err();
            assert_eq!(
                crate::error::error_code(&e),
                Some("RIVET_LOAD_WAREHOUSE_REJECTED")
            );
            assert_eq!(e.to_string(), text);
            assert_eq!(asked, 1);
        }
        assert!(missing_snowflake_place(snowflake::Place::Held, "d", "s").is_none());
    }

    /// A warehouse that does not answer within the budget is a warning, and the check goes on.
    #[test]
    fn a_warehouse_that_never_answers_costs_the_budget_and_is_not_a_refusal() {
        let cfg = probe_config(SF_LOAD, None);
        let ask: Arc<Ask> = Arc::new(|_, _| {
            std::thread::sleep(std::time::Duration::from_secs(30));
            Ok(None)
        });
        let started = std::time::Instant::now();
        let out = probe_with(
            &cfg,
            &cfg.exports,
            std::time::Duration::from_millis(200),
            ask,
        );
        assert!(out.is_ok(), "{out:?}");
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
    }

    /// One budget covers every question of a check: a first question that spends it leaves the second unasked.
    #[test]
    fn the_budget_is_shared_by_every_question_of_the_check() {
        let cfg = probe_config(BQ_LOAD, Some("/k.json"));
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = Arc::clone(&count);
        let ask: Arc<Ask> = Arc::new(move |_, _| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_secs(30));
            Ok(None)
        });
        let started = std::time::Instant::now();
        let out = probe_with(
            &cfg,
            &cfg.exports,
            std::time::Duration::from_millis(200),
            ask,
        );
        assert!(out.is_ok(), "{out:?}");
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
    }

    const COUNT: &str = "SELECT count() FROM system.databases WHERE name = 'd'";
    const SHOW: &str = "SHOW TABLES FROM `d`";
    const EXISTS: &str = "EXISTS DATABASE `d`";
    const UNKNOWN_DB: &str =
        "Code: 81. DB::Exception: Database d does not exist. (UNKNOWN_DATABASE)";
    const NO_GRANT: &str = "Code: 497. DB::Exception: u: Not enough privileges. (ACCESS_DENIED)";

    /// A ClickHouse database that is not there is refused with the code the load's `UNKNOWN_DATABASE` answer gets.
    #[test]
    fn a_missing_clickhouse_database_is_refused_by_check_with_the_loads_code() {
        let (out, seen) = clickhouse_probed(|sql| match sql {
            COUNT => (200, "0\n".into()),
            _ => (404, UNKNOWN_DB.into()),
        });
        let e = out.unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND")
        );
        assert_eq!(
            e.to_string(),
            "ClickHouse database `d` does not exist, so `rivet load` would fail its first \
             statement with `UNKNOWN_DATABASE`; rivet does not create databases. Create it \
             (`CREATE DATABASE d`) and grant user `u` the privileges the load needs, then re-run \
             `rivet check`"
        );
        assert_eq!(seen, vec![COUNT, SHOW]);
    }

    /// A database the server holds and the user has no grant on is refused with the load's code for that answer, and its remedy is a grant.
    #[test]
    fn a_clickhouse_database_without_a_grant_is_refused_with_a_grant_remedy() {
        for (status, code) in [
            (500, "RIVET_LOAD_WAREHOUSE_REJECTED"),
            (403, "RIVET_LOAD_WAREHOUSE_ACCESS_DENIED"),
        ] {
            let (out, seen) = clickhouse_probed(move |sql| match sql {
                COUNT => (200, "0\n".into()),
                SHOW => (200, String::new()),
                _ => (status, NO_GRANT.into()),
            });
            let e = out.unwrap_err();
            assert_eq!(crate::error::error_code(&e), Some(code), "{status}");
            let load = warehouse_http_error(status, String::new());
            assert_eq!(crate::error::error_code(&load), Some(code), "{status}");
            assert_eq!(
                crate::error::classify_exit(&e),
                crate::error::classify_exit(&load),
                "{status}"
            );
            assert_eq!(crate::error::classify_exit(&e), 1, "{status}");
            assert_eq!(
                e.to_string(),
                "ClickHouse database `d` exists but user `u` holds no grant on it (the server \
                 answers `ACCESS_DENIED`), so `rivet load` would fail its first statement with \
                 the same refusal; the database is not missing and `CREATE DATABASE` is not the \
                 remedy. Grant the user the privileges the load needs (`GRANT SELECT, INSERT, \
                 ALTER ADD COLUMN, CREATE TABLE, DROP TABLE, CREATE VIEW, DROP VIEW ON d.* TO \
                 u`), then re-run `rivet check`"
            );
            assert_eq!(seen, vec![COUNT, SHOW, EXISTS], "{status}");
        }
    }

    /// A database the user sees passes, and an answer that cannot say is a warning.
    #[test]
    fn a_held_clickhouse_database_passes_and_an_answer_that_cannot_say_is_not_a_refusal() {
        let (out, seen) = clickhouse_probed(|_| (200, "1\n".into()));
        assert!(out.is_ok(), "{out:?}");
        assert_eq!(seen, vec![COUNT]);
        let (out, seen) = clickhouse_probed(|sql| match sql {
            COUNT => (200, "0\n".into()),
            _ => (200, "1\n".into()),
        });
        assert!(out.is_ok(), "{out:?}");
        assert_eq!(seen, vec![COUNT, SHOW, EXISTS]);
        for status in [401, 403] {
            let (out, seen) = clickhouse_probed(move |_| (status, "Code: 516".into()));
            assert!(out.is_ok(), "{status}: {out:?}");
            assert_eq!(seen, vec![COUNT], "{status}");
        }
        let (out, seen) = clickhouse_probed(|sql| match sql {
            COUNT => (200, "0\n".into()),
            _ => (500, "Code: 999. DB::Exception: Keeper".into()),
        });
        assert!(out.is_ok(), "{out:?}");
        assert_eq!(seen, vec![COUNT, SHOW]);
        let (out, seen) = clickhouse_probed(|sql| match sql {
            COUNT => (200, "0\n".into()),
            SHOW => (200, String::new()),
            _ => (500, UNKNOWN_DB.into()),
        });
        let e = out.unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_WAREHOUSE_REJECTED")
        );
        assert!(e.to_string().contains("does not exist"), "{e:#}");
        assert_eq!(seen, vec![COUNT, SHOW, EXISTS]);
    }

    /// `rivet check`'s probe of a ClickHouse at a loopback stand that answers each statement by `answer`, and the statements it was sent.
    fn clickhouse_probed(
        answer: impl Fn(&str) -> (u16, String) + Send + 'static,
    ) -> (Result<()>, Vec<String>) {
        use bq_rest::stand::Stand;
        crate::host_env::set("RIVET_CH_PROBE_TEST_PASSWORD", "x");
        let stand = Stand::start(move |r, _| answer(&r.text));
        let load = format!(
            "load:\n  target: clickhouse\n  url: \"{}\"\n  database: d\n  user: u\n  \
             password_env: RIVET_CH_PROBE_TEST_PASSWORD\n",
            stand.endpoint()
        );
        let cfg = probe_config(&load, None);
        let out = probe_load_target(&cfg, &cfg.exports);
        let seen = stand.seen();
        assert!(
            seen.iter().all(|r| r.authorization == "Basic dTp4"),
            "every statement is sent as `u` with the password the env names: {seen:?}"
        );
        let sent = seen.into_iter().map(|r| r.text).collect();
        (out, sent)
    }

    /// A bucket-root staging prefix, an unreadable probe answer and a warehouse HTTP status name their codes.
    #[test]
    fn prefix_probe_and_http_failures_carry_their_codes() {
        assert_eq!(
            coded(split_object_uri("gs://b/")),
            (Some("RIVET_LOAD_STAGING_PREFIX_INVALID"), 1)
        );
        assert_eq!(
            coded(ObjectKind::from_probe(3)),
            (Some("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE"), 6)
        );
        for (status, code) in [
            (401, "RIVET_LOAD_WAREHOUSE_AUTH_FAILED"),
            (403, "RIVET_LOAD_WAREHOUSE_ACCESS_DENIED"),
            (404, "RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND"),
            (400, "RIVET_LOAD_WAREHOUSE_REJECTED"),
        ] {
            let e = warehouse_http_error(status, format!("HTTP {status}: no"));
            assert_eq!(crate::error::error_code(&e), Some(code));
            assert_eq!(e.to_string(), format!("HTTP {status}: no"));
        }
    }

    /// A stop held by another live rivet process exits retryable (2) with its code, bare and through a load's pre-write seam; no refusal's remedy is to wait.
    #[test]
    fn a_stop_held_by_a_live_holder_exits_retryable_with_its_code() {
        use crate::error::{Code, CodedError, ErrorKind, assert_coded, codes};
        let busy: Vec<Code> = codes::ALL
            .iter()
            .copied()
            .filter(|c| c.kind == ErrorKind::Busy)
            .collect();
        assert_eq!(
            busy.iter().map(|c| c.id).collect::<Vec<_>>(),
            [
                "RIVET_STATE_RUN_IN_PROGRESS",
                "RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN",
                "RIVET_STATE_LOCK_TIMEOUT",
                "RIVET_STATE_LEASE_LOST",
                "RIVET_STATE_RUN_LEASE_LOST",
                "RIVET_LOAD_TABLE_BUSY"
            ]
        );
        let waits_refused: Vec<&str> = codes::ALL
            .iter()
            .filter(|c| c.kind == ErrorKind::Refusal && c.action.starts_with("wait for"))
            .map(|c| c.id)
            .collect();
        assert_eq!(
            waits_refused,
            Vec::<&str>::new(),
            "a refusal whose remedy is to wait"
        );
        for code in busy {
            let bare = || anyhow::Error::new(CodedError::new(code, "held"));
            assert_coded(&bare().context("export 'orders'"), code.id, 2);
            let stop = crate::load::before_write::<()>(Err(bare())).unwrap_err();
            assert_coded(&stop, code.id, 2);
        }
    }

    /// A stop before the warehouse write exits as what stopped it, and names its code.
    #[test]
    fn a_stop_before_the_write_keeps_the_code_and_the_exit_class_of_its_cause() {
        use crate::error::{CodedError, classify_exit, codes, error_code};
        type Cause = fn() -> anyhow::Error;
        let causes: Vec<(Cause, i32, Option<&str>)> = vec![
            (
                || anyhow::Error::new(CodedError::new(codes::LOAD_TARGET_NOT_RIVETS, "foreign")),
                5,
                Some("RIVET_LOAD_TARGET_NOT_RIVETS"),
            ),
            (
                || {
                    anyhow::Error::new(CodedError::new(
                        codes::LOAD_ADOPTION_COLUMN_MISMATCH,
                        "columns",
                    ))
                },
                5,
                Some("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH"),
            ),
            (
                || crate::manifest::ManifestInconsistency::DuplicatePartId(1).into(),
                3,
                None,
            ),
            (|| anyhow::anyhow!("connection reset by peer"), 2, None),
            (|| anyhow::anyhow!("no partition statistics"), 1, None),
        ];
        for (cause, exit, code) in causes {
            let stop = crate::load::before_write::<()>(Err(cause()))
                .unwrap_err()
                .context("loading orders");
            assert!(stop.is::<crate::load::Refused>());
            assert_eq!(
                (classify_exit(&stop), error_code(&stop)),
                (exit, code),
                "{stop:#}"
            );
            assert_eq!(
                (classify_exit(&cause()), error_code(&cause())),
                (exit, code),
                "the bare cause reads the same"
            );
        }
    }
}
