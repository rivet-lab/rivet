//! Warehouse load layer — the `TargetLoader` seam, its per-warehouse adapters, and the warehouse-neutral load driver.

pub use crate::destination::gcs::{GcsStore, Seen, StoreWriter};
use crate::types::target::{TargetColumnSpec, TargetStatus};
use anyhow::{OrCode as _, Result};
use std::sync::Arc;

pub(crate) mod cdc;
pub(crate) mod compact;
pub(crate) mod held_types;
pub(crate) mod key_change;
pub(crate) mod ledger;
pub(crate) mod lost_column;
pub(crate) mod merge;
pub(crate) mod missing_tables;
pub(crate) mod move_target;
pub(crate) mod one_column;
pub(crate) mod orchestrate;
pub(crate) mod part_lists;
pub(crate) mod part_pos;
pub(crate) mod partition_budget;
pub(crate) mod pin;
pub(crate) mod plan;
pub(crate) mod pool;
pub(crate) mod reconcile;
pub(crate) mod renamed;
pub(crate) mod result;
pub(crate) mod staging;
pub(crate) mod target;
pub(crate) mod target_range;
pub(crate) mod type_change;

pub use crate::load_settings::LoadMode;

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

/// The rows a statement added to `table`, from its counts around it; a table that shrank under the load is refused.
pub fn rows_added(table: &str, before: u64, after: u64) -> Result<u64> {
    after.checked_sub(before).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::LOAD_COUNT_MISMATCH,
            format!(
                "`{table}` held {before} rows before the load and {after} after it: something else \
                 removed rows from it at the same time"
            ),
        )
    })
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
    /// The table itself: the changes are merged into it as they load.
    Table,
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
    pub fn from_probe(code: u64) -> Result<Self> {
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

    /// The server the load writes to, as [`target::Warehouse::server_key`] spells it; empty where [`TargetLoader::fqtn`] alone tells two servers' tables apart.
    fn server(&self) -> String;

    /// Overwrite `table` with the Parquet at `uris` in the native column types of `specs`: land them beside `table`, pass the warehouse's own count to [`check_staged_rows`], and only then replace it.
    fn materialize(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        expected_rows: Option<u64>,
    ) -> Result<u64>;

    /// Append the CDC change Parquet into `<table>__changes` (created if absent), prepending the `__op` / `__pos` / `__seq` meta columns to `specs`. With `over_held`, a mark higher than any given before, the rows appended win over the ones the log holds at an equal cursor value: `__seq` ranks them, the higher first and NULL as 0.
    fn append_changelog(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        pk: &[String],
        over_held: Option<i64>,
    ) -> Result<u64>;

    /// Merge `<table>__changes` (the base-and-buffer layout's per-cycle buffer) into the base `table` and drop the buffer.
    fn compact(
        &self,
        table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
        _order: cdc::CompactOrder,
    ) -> Result<CompactReport>;

    /// Buffer a tombstone into `<table>__changes` for every live row of the base `table` whose key the buffer does not hold, after a re-baseline joined the buffer.
    fn flag_absent_from_buffer(
        &self,
        table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
    ) -> Result<u64>;

    /// The warehouse this adapter targets — lets the shared driver build the current-state view SQL (dialect keyword + identifier quoting) in ONE place per mode instead of once per adapter.
    fn warehouse(&self) -> &'static dyn target::Warehouse;

    /// Run a `CREATE OR REPLACE VIEW` statement its way (e.g.
    fn create_view(&self, table: &str, view_sql: &str) -> Result<()>;

    /// Build the current-state view `<table>` over `<table>__changes`.
    fn create_current_view(
        &self,
        table: &str,
        pk: &[&str],
        order: &cdc::CompactOrder,
    ) -> Result<()>;

    /// Whether `<table>__changes` holds a row of an earlier load, a baseline row or a change.
    fn changes_has_prior_changes(&self, table: &str) -> Result<bool>;

    /// What `table` currently is: absent, a table, a view, or another object.
    fn object_kind(&self, table: &str) -> Result<ObjectKind>;

    /// `(columns in table, how many of them are among names)`, compared case-insensitively.
    fn column_overlap(&self, table: &str, names: &[&str]) -> Result<(u64, u64)>;

    /// The columns of the tables among `names`, each with its type, where [`target::Warehouse::type_clash`] tells that type from another; views and absent names are left out, and a target whose types never clash answers none.
    fn held_types(&self, names: &[String]) -> Result<Vec<HeldType>>;

    /// The names of the columns of `table`; none when it is absent or no table.
    fn column_names(&self, table: &str) -> Result<Vec<String>>;

    /// Whether the warehouse takes both for one column.
    fn same_column(&self, a: &str, b: &str) -> bool;

    /// Row count of `table`.
    fn row_count(&self, table: &str) -> Result<u64>;

    /// Rename `table` to `<table>__changes` and add `__op` / `__pos` / `__seq` (NULL on every existing row), keeping its rows, partitioning and clustering.
    fn adopt_as_changelog(&self, table: &str) -> Result<()>;

    /// Refuse, before any write, what [`TargetLoader::append_changelog`] would refuse once `table` is its change log.
    fn check_adoption(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        pk: &[String],
    ) -> Result<()>;

    /// The warehouse's shape control, when it has one.
    fn shape(&self) -> Option<&dyn ShapeControl>;

    /// The warehouse's way to rename a column, when it has one.
    fn renames(&self) -> Option<&dyn renamed::RenameControl>;

    /// The target's own merge of changes into `<table>`, when it keeps no change log.
    fn merges(&self) -> Option<&dyn merge::MergeControl>;
}

/// One column of a loaded table and its type in the warehouse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldType {
    pub table: String,
    pub column: String,
    pub held: crate::types::target::TargetType,
}

/// Build the current-state view `<table>` over `<table>__changes` on `loader`.
pub fn create_current_view<L: TargetLoader + ?Sized>(
    loader: &L,
    table: &str,
    pk: &[&str],
    order: &cdc::CompactOrder,
) -> Result<()> {
    let view = loader.fqtn(table);
    let changes = loader.fqtn(&format!("{table}__changes"));
    let sql = match order {
        cdc::CompactOrder::Cdc(engine) => {
            cdc::dedup_view_sql(loader.warehouse(), &view, &changes, pk, *engine)
        }
        cdc::CompactOrder::Cursor(cursor) => {
            cdc::inc_dedup_view_sql(loader.warehouse(), &view, &changes, pk, cursor)
        }
    };
    loader.create_view(table, &sql)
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
        eprintln!("{}", loader.warehouse().shape_unverified_note(&changes));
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
pub fn column_list(cols: &[String]) -> String {
    if cols.is_empty() {
        return "nothing".to_string();
    }
    cols.iter()
        .map(|c| format!("`{c}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub use crate::error::{JobLeft, JobWaitTimeout, Refused};

/// Mark whatever went wrong before any warehouse write as a stop, not a failure.
pub fn before_write<T>(r: Result<T>) -> Result<T> {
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
         to base+buffer, drop the view and `{buffer_fqtn}`, set a new `destination.prefix`, then \
         `rivet run` and `rivet load`; to stay on the view, \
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
pub fn refuse_stale_buffer(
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
pub fn refused(code: crate::error::Code, reason: String) -> anyhow::Error {
    anyhow::Error::new(Refused(crate::error::coded(code, reason)))
}

/// Whether an HTTP status says the warehouse, or a proxy before it, is overloaded or away, never that it refused the request.
pub fn is_busy_status(status: u16) -> bool {
    matches!(status, 429 | 502..=504)
}

/// The code a warehouse's non-2xx HTTP status stops a load with.
pub fn warehouse_http_code(status: u16) -> crate::error::Code {
    use crate::error::codes;
    match status {
        401 => codes::LOAD_WAREHOUSE_AUTH_FAILED,
        403 => codes::LOAD_WAREHOUSE_ACCESS_DENIED,
        404 => codes::LOAD_WAREHOUSE_OBJECT_NOT_FOUND,
        s if seeded!("busy-warehouse-read-as-rejected", false, is_busy_status(s)) => {
            codes::LOAD_WAREHOUSE_UNAVAILABLE
        }
        _ => codes::LOAD_WAREHOUSE_REJECTED,
    }
}

/// A warehouse's non-2xx HTTP answer, coded by what its status says went wrong.
pub fn warehouse_http_error(status: u16, message: String) -> anyhow::Error {
    crate::error::coded(warehouse_http_code(status), message)
}

/// The placeholder a retry loop starts from; every loop replaces it on its first attempt.
pub fn no_attempt_made() -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::INTERNAL_LOAD_INVARIANT,
        "no attempt made",
    )
}

pub fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    let head: String = s.chars().take(max).collect();
    format!("{head}…")
}

/// How long `rivet check` waits in all for the warehouse to say whether the place a load writes to exists.
const PROBE_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

/// The place a `load:` block names, found missing or refused, and the code and sentence `rivet load` would stop with.
pub struct Missing {
    pub code: crate::error::Code,
    pub text: String,
}

/// What one warehouse answers: the place is missing or refused, held (`None`), or the question could not be answered.
pub trait Ask:
    Fn(&plan::LoadTarget, &crate::config::DestinationCredential) -> Result<Option<Missing>>
    + Send
    + Sync
{
}

impl<
    T: Fn(&plan::LoadTarget, &crate::config::DestinationCredential) -> Result<Option<Missing>>
        + Send
        + Sync,
> Ask for T
{
}

/// `rivet check`'s read of the warehouse a `load:` block names: a BigQuery dataset, ClickHouse database, or Snowflake database or schema the warehouse does not show, or shows and refuses the load's login, is refused as the load's first statement refuses it.
pub fn probe_load_target(
    config: &crate::config::Config,
    exports: &[crate::config::ExportConfig],
    targets: &Arc<dyn target::Targets>,
) -> Result<()> {
    let asked = targets.clone();
    probe_with(
        config,
        exports,
        PROBE_BUDGET,
        targets.as_ref(),
        Arc::new(move |target, credential| asked.ask_warehouse(target, credential)),
    )
}

/// [`probe_load_target`] over `ask`, every question together given `budget` to answer.
pub fn probe_with(
    config: &crate::config::Config,
    exports: &[crate::config::ExportConfig],
    budget: std::time::Duration,
    targets: &dyn target::Targets,
    ask: Arc<dyn Ask>,
) -> Result<()> {
    let Some(section) = &config.load else {
        return Ok(());
    };
    if seeded!("check-leaves-warehouse-target-unprobed", true, false) {
        return Ok(());
    }
    let warehouse = targets.warehouse_of(&section.target);
    let place = warehouse.place(&section.target.namespace());
    let deadline = std::time::Instant::now() + budget;
    let mut asked: Vec<crate::config::DestinationCredential> = Vec::new();
    for export in exports {
        if !warehouse.reads_from(export.destination.destination_type) {
            continue;
        }
        let credential = if warehouse.asks_with_the_destination_credential() {
            crate::config::DestinationCredential::choose(
                &export.destination,
                &format!("export '{}'", export.name),
            )?
        } else {
            crate::config::DestinationCredential::Ambient
        };
        if asked.contains(&credential) {
            continue;
        }
        let left = deadline
            .checked_duration_since(std::time::Instant::now())
            .unwrap_or_default();
        if left.is_zero() {
            log::warn!(
                target: "rivet::load", "check: did not ask {} with the credential of export '{}': the {} s `rivet \
                 check` gives the warehouse were spent",
                place,
                export.name,
                budget.as_secs()
            );
            continue;
        }
        match ask_within(left, budget, &ask, &section.target, &credential) {
            Ok(Some(Missing { code, text })) => return Err(crate::error::coded(code, text)),
            Ok(None) => {}
            Err(e) => log::warn!(
                target: "rivet::load", "check: could not confirm {} exists ({e:#}); `rivet load` asks the warehouse with \
                 the same credential",
                place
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
    ask: &Arc<dyn Ask>,
    target: &plan::LoadTarget,
    credential: &crate::config::DestinationCredential,
) -> Result<Option<Missing>> {
    use std::sync::mpsc::RecvTimeoutError;
    let (tx, rx) = std::sync::mpsc::channel();
    let (ask, target, credential) = (Arc::clone(ask), target.clone(), credential.clone());
    std::thread::spawn(move || {
        crate::error::best_effort(
            "handing over a late warehouse answer",
            tx.send(ask(&target, &credential)),
        );
    });
    rx.recv_timeout(left).map_err(|e| match e {
        RecvTimeoutError::Timeout => crate::error::coded(
            crate::error::codes::LOAD_WAREHOUSE_UNAVAILABLE,
            format!(
                "no answer within the {} s budget of the check",
                budget.as_secs()
            ),
        ),
        RecvTimeoutError::Disconnected => crate::error::coded(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "the check of the warehouse stopped before it had an answer",
        ),
    })?
}

/// Whether an existing warehouse table is one rivet loaded, per the load ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ownership {
    Own,
    Foreign,
    /// No load into it is on record for the server `here`, and loads into a table of its name are for the servers `known`.
    Elsewhere {
        known: Vec<String>,
        here: String,
    },
    /// No load into it is on record as landed, and one is on record as started: stopped, failed, or its last ledger write lost.
    Unfinished,
    /// The ledger could not answer.
    Unreadable,
}

/// What the ledger says of a table whose loads went to the servers `known` and not to `here`, and the command for a server that moved.
pub(crate) fn elsewhere_reason(known: &[String], here: &str) -> String {
    let from = match known {
        [one] => one.as_str(),
        _ => "<the one that moved>",
    };
    let known = known.join("`, `");
    format!(
        "this state DB's load ledger records rivet's loads into that name on the server `{known}`, \
         not on `{here}`, which this config names. If this is the same server under a new address, or a \
         copy that holds every row loaded there, run `rivet state move-target -c <config> \
         --from {from} --to {here}` and load again"
    )
}

/// Refuse to touch a table rivet did not load.
fn ensure_own(fqtn: &str, ownership: &Ownership, verb: &str, kind: ObjectKind) -> Result<()> {
    let way_on = match kind {
        ObjectKind::View => format!(
            "It is a view and holds no rows of its own: drop it, do not rename it, and then drop \
             or rename its change log `{fqtn}__changes` when there is one. Or load into another table"
        ),
        ObjectKind::Absent | ObjectKind::Table | ObjectKind::Other => {
            "Drop or rename it, or load into another table".to_string()
        }
    };
    match ownership {
        Ownership::Own => Ok(()),
        Ownership::Foreign => crate::rivet_bail!(
            crate::error::codes::LOAD_TARGET_NOT_RIVETS,
            "refusing to {verb} `{fqtn}`: it exists, and this state DB's load ledger has no \
             record of a successful rivet load into it — it may hold someone else's data, or \
             what a first rivet load that never completed left behind (such a load consumed no \
             run, so the next load delivers its rows again), or what rivet loaded before this \
             state was put back from an older copy (then `rivet state reset -c <config> --export \
             <name>` and `rivet run` deliver the whole table again for the next load). {way_on}"
        ),
        Ownership::Elsewhere { known, here } => crate::rivet_bail!(
            crate::error::codes::LOAD_TARGET_NOT_RIVETS,
            "refusing to {verb} `{fqtn}`: it exists, and {}. {way_on}",
            elsewhere_reason(known, here)
        ),
        Ownership::Unfinished => crate::rivet_bail!(
            crate::error::codes::LOAD_TARGET_NOT_RIVETS,
            "refusing to {verb} `{fqtn}`: it exists, and this state DB's load ledger has no \
             record of a successful rivet load into it, only of one that started writing and is \
             not recorded as finished: it was stopped, it failed, or its last ledger write was \
             lost. What stands there may be that load's rows or someone else's data. That load \
             consumed no run, so the next load delivers its rows again from the staged files; a \
             run whose staged files are gone has to be exported again. {way_on}"
        ),
        Ownership::Unreadable => crate::rivet_bail!(
            crate::error::codes::LOAD_LEDGER_UNREADABLE,
            "refusing to {verb} `{fqtn}`: it exists, and the load ledger could not be read to \
             confirm rivet loaded it, so the table may hold someone else's data and the record \
             that would prove otherwise is unavailable. Fix the state backend and re-run; \
             nothing was written"
        ),
    }
}

/// `ownership`, or `Own` where the table itself says rivet made it, whatever the ledger knows.
fn vouched(loader: &dyn TargetLoader, ownership: Ownership) -> Result<Ownership> {
    match loader.merges() {
        Some(table) if ownership != Ownership::Own && table.is_rivets()? => Ok(Ownership::Own),
        Some(_) | None => Ok(ownership),
    }
}

/// The question every load asks before its first write.
pub fn ensure_target_own(
    loader: &dyn TargetLoader,
    table: &str,
    appends: bool,
    ownership: Ownership,
) -> Result<()> {
    let ownership = vouched(loader, ownership)?;
    if ownership == Ownership::Own {
        return Ok(());
    }
    let (at_table, log) = match appends {
        true => ("replace", Some(format!("{table}__changes"))),
        false => ("overwrite", None),
    };
    let names = std::iter::once((table.to_string(), at_table))
        .chain(log.into_iter().map(|name| (name, "append to")));
    for (name, verb) in names {
        let kind = loader.object_kind(&name)?;
        if kind != ObjectKind::Absent {
            ensure_own(&loader.fqtn(&name), &ownership, verb, kind)?;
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
            let ownership = vouched(loader, ownership)?;
            ensure_own(&fqtn, &ownership, "overwrite", ObjectKind::Table)?;
            let Some(shape) = loader.shape() else {
                eprintln!("{}", loader.warehouse().shape_unverified_note(&fqtn));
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

pub use crate::types::ident::is_safe_load_ident;
pub(crate) use crate::types::ident::latin_fold;

/// Refuse any Parquet URI that can't be splice-safely single-quoted into the warehouse load statement.
pub fn ensure_safe_load_uris(uris: &[String]) -> Result<()> {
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

/// Refuse a target table whose name the loader cannot splice into SQL.
pub(crate) fn admit_table_name(table: &str) -> Result<()> {
    if table.is_empty() || !table.split('.').all(is_safe_load_ident) {
        crate::rivet_bail!(
            crate::error::codes::LOAD_IDENTIFIER_UNSAFE,
            "cannot load: target table `{}` is not a plain (optionally dotted) SQL identifier — \
             the loader splices it into DDL/COPY. Export it with `query:` under a plain `name:`, \
             which its warehouse table then takes, or rename the source table.",
            table.escape_default()
        );
    }
    Ok(())
}

/// Refuse a load whose specs can't materialize.
pub fn validate_specs(table: &str, specs: &[TargetColumnSpec]) -> Result<()> {
    if specs.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "no column specs for `{table}` — nothing to build a schema from"
        );
    }
    admit_table_name(table)?;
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
    admit_column_names(table, specs)?;
    admit_column_types(table, specs)
}

/// Refuses two columns of one name: a table holds one of them, and a file read by name gives one value for both.
pub(crate) fn admit_column_names(table: &str, specs: &[TargetColumnSpec]) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    let twice = specs.iter().find(|s| !seen.insert(s.column_name.as_str()));
    if let Some(twice) = twice
        && seeded!("load-admits-two-columns-of-one-name", false, true)
    {
        crate::rivet_bail!(
            crate::error::codes::LOAD_IDENTIFIER_UNSAFE,
            "cannot load `{table}`: the export delivers more than one column named `{}`, and a table \
             holds one — give each its own alias in the export's `query:`",
            twice.column_name.escape_default()
        );
    }
    Ok(())
}

/// Refuses columns the warehouse has no type for, each with the reason and the way out.
pub(crate) fn admit_column_types(table: &str, specs: &[TargetColumnSpec]) -> Result<()> {
    let failed: Vec<String> = specs
        .iter()
        .filter(|s| s.status == TargetStatus::Fail)
        .map(|s| match &s.note {
            Some(why) => format!("{} ({why})", s.column_name),
            None => s.column_name.clone(),
        })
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

    Ok(LoadReport {
        rows_loaded,
        target_table: loader.fqtn(table),
        source_cleaned: false,
    })
}

/// Fail a whole-table load whose staged copy, as the warehouse counts it, is not the row count its runs declare: `discard` drops the copy and the table keeps what it held.
pub fn check_staged_rows(
    fqtn: &str,
    staged: u64,
    expected: Option<u64>,
    discard: impl FnOnce(),
) -> Result<()> {
    if let Some(expected) = expected
        && seeded!("load-replaces-before-the-count", false, staged != expected)
    {
        discard();
        crate::rivet_bail!(
            crate::error::codes::LOAD_COUNT_MISMATCH,
            "count validation failed for `{fqtn}`: the warehouse counted {staged} staged rows, \
             expected {expected} — the table was not replaced and keeps what it held; NOT cleaning \
             up source; investigate before re-running"
        );
    }
    Ok(())
}

/// Refuse a whole-table load that landed another row count than its runs declare.
pub fn check_loaded_rows(fqtn: &str, rows_loaded: u64, expected: Option<u64>) -> Result<()> {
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

/// What an append-mode load lands: the target, the table, its columns and parts, the expected delta and the ownership verdict.
#[derive(Clone)]
pub struct Append<'a> {
    pub loader: &'a dyn TargetLoader,
    pub table: &'a str,
    pub specs: &'a [TargetColumnSpec],
    pub uris: &'a [String],
    pub pk: &'a [String],
    pub expected_delta: Option<u64>,
    pub ownership: Ownership,
    /// The rows may be another version of ones the log holds: at an equal cursor value they win.
    pub outranks_held: bool,
    /// The renames some of the parts were written before.
    pub renames: &'a renamed::Renames,
}

/// Append the parts of `a`, each read under the names its file holds; the rows added.
fn append_parts(a: &Append<'_>, over_held: Option<i64>) -> Result<u64> {
    a.renames
        .groups(a.specs, a.uris)?
        .iter()
        .map(|g| {
            a.loader
                .append_changelog(a.table, &g.specs, &g.uris, a.pk, over_held)
        })
        .sum()
}

/// The mark that ranks the rows of `a` over the ones its log holds, when they may be other versions of them.
fn mark_over_held(a: &Append<'_>) -> Result<Option<i64>> {
    let log = format!("{}__changes", a.table);
    let outranks = seeded!("equal-cursor-serves-any-version", false, a.outranks_held);
    if !outranks || a.loader.object_kind(&log)? == ObjectKind::Absent {
        return Ok(None);
    }
    Ok(Some(chrono::Utc::now().timestamp_micros()))
}

/// **CDC load driver.** Append the change log, gate the appended delta against `expected_delta` (`None` skips the gate), (re)build the current-state dedup view.
#[allow(private_interfaces)]
/// The shared append-log + dedup-view driver for the two append modes (CDC and incremental).
fn append_and_view(
    a: Append<'_>,
    rebuild_changelog: bool,
    label: &str,
    build_view: impl Fn(&dyn TargetLoader) -> Result<()>,
) -> Result<CdcLoadReport> {
    let Append {
        loader,
        table,
        specs,
        uris,
        pk,
        expected_delta,
        ownership: _,
        outranks_held: _,
        renames: _,
    } = a;
    before_write(append_preflight(loader, table, specs, uris, pk, label))?;

    let adopted = adopt_full_load_table(&a, rebuild_changelog)?;
    if let Some(rows) = adopted {
        crate::test_hook::maybe_panic_at("load_after_adopt");
        seeded!("load-append-fails-with-no-table", (), build_view(loader)?);
        eprintln!(
            "  note: `{}` held {rows} rows from an earlier full load — it is now `{}`, the change \
             log this load appends to, and the name becomes the current-state view",
            loader.fqtn(table),
            loader.fqtn(&format!("{table}__changes"))
        );
    }
    settle_changelog_shape(loader, table, rebuild_changelog)?;
    let over_held = mark_over_held(&a)?;

    let rows_appended = append_parts(&a, over_held)?;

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
    after_append();

    Ok(CdcLoadReport {
        rows_appended,
        changes_table: loader.fqtn(&format!("{table}__changes")),
        target: loader.fqtn(table),
        target_kind: ChangelogTarget::View,
        source_cleaned: false,
        baseline: None,
    })
}

/// The point where the target holds the rows and the ledger does not say so yet.
pub(crate) fn after_append() {
    crate::test_hook::maybe_panic_at("load_after_append");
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
#[allow(private_interfaces)]
pub fn adopt_full_load_table(a: &Append<'_>, rebuild: bool) -> Result<Option<u64>> {
    let &Append {
        loader,
        table,
        specs,
        uris,
        pk,
        ..
    } = a;
    if !before_write(adoptable(loader, table, specs, a.ownership.clone()))? {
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
    seeded!(
        "load-adopts-before-asking",
        (),
        before_write(loader.check_adoption(table, specs, uris, pk))?
    );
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

/// How many of `specs` the table lacks though the runs tell what its rows hold there: the append adds each with that value.
fn told_of_the_older_rows(
    loader: &dyn TargetLoader,
    table: &str,
    specs: &[TargetColumnSpec],
) -> Result<u64> {
    let told: Vec<&TargetColumnSpec> = seeded!(
        "adoption-refuses-a-filled-column",
        Vec::new(),
        specs.iter().filter(|s| s.fill.is_some()).collect()
    );
    if told.is_empty() {
        return Ok(0);
    }
    let held = loader.column_names(table)?;
    let lacks =
        |s: &&&TargetColumnSpec| !held.iter().any(|h| loader.same_column(h, &s.column_name));
    u64::try_from(told.iter().filter(lacks).count())
        .or_code(&crate::error::codes::INTERNAL_LOAD_INVARIANT)
}

/// Whether `<table>` is a whole-table load this append may turn into its change log.
pub fn adoptable(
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
    ensure_own(
        &loader.fqtn(table),
        &ownership,
        "turn into a change log",
        ObjectKind::Table,
    )?;
    let names: Vec<&str> = specs
        .iter()
        .map(|s| s.column_name.as_str())
        .filter(|c| !cdc::is_meta_column(c))
        .collect();
    let (total, matched) = loader.column_overlap(table, &names)?;
    let told = told_of_the_older_rows(loader, table, specs)?;
    if total != matched || u64::try_from(names.len()).ok() != matched.checked_add(told) {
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

#[allow(private_interfaces)]
pub fn run_load_cdc(
    a: Append<'_>,
    engine: crate::config::SourceType,
    rebuild_changelog: bool,
) -> Result<CdcLoadReport> {
    let pk = a.pk;
    let table = a.table;
    append_and_view(a, rebuild_changelog, "CDC", |l| {
        let pk_refs: Vec<&str> = pk.iter().map(String::as_str).collect();
        l.create_current_view(table, &pk_refs, &cdc::CompactOrder::Cdc(engine))
    })
}

/// Append a base-and-buffer stream's change Parquet into `<table>__changes`.
#[allow(private_interfaces)]
pub fn run_load_buffer(a: Append<'_>, label: &str) -> Result<CdcLoadReport> {
    let Append {
        loader,
        table,
        specs,
        uris,
        pk,
        expected_delta,
        ownership: _,
        outranks_held: _,
        renames: _,
    } = a;
    before_write(append_preflight(loader, table, specs, uris, pk, label))?;
    seeded!(
        "load-append-writes-before-asking",
        Ok(()),
        before_write(ensure_target_own(loader, table, true, a.ownership.clone()))
    )?;
    let over_held = mark_over_held(&a)?;
    let rows_appended = append_parts(&a, over_held)?;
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
    Ok(CdcLoadReport {
        rows_appended,
        changes_table: loader.fqtn(&format!("{table}__changes")),
        target: loader.fqtn(table),
        target_kind: ChangelogTarget::Base,
        source_cleaned: false,
        baseline: None,
    })
}

/// Load an INCREMENTAL export's delta: APPEND the parquet into `<table>__changes` (reusing the CDC changelog append.
#[allow(private_interfaces)]
pub fn run_load_incremental(
    a: Append<'_>,
    cursor_column: &str,
    rebuild_changelog: bool,
) -> Result<CdcLoadReport> {
    let pk = a.pk;
    let table = a.table;
    before_write(cursor_preflight(table, a.specs, cursor_column))?;
    let cursor = cdc::CursorKey::of(cursor_column, a.specs);
    append_and_view(a, rebuild_changelog, "incremental", |l| {
        let pk_refs: Vec<&str> = pk.iter().map(String::as_str).collect();
        l.create_current_view(table, &pk_refs, &cdc::CompactOrder::Cursor(cursor.clone()))
    })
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
pub fn split_object_uri(uri: &str) -> Result<(&str, &str)> {
    let (bucket, key) = ["gs://", "s3://", "az://", "file://"]
        .iter()
        .find_map(|s| uri.strip_prefix(s))
        .and_then(|rest| rest.split_once('/'))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_LOAD_INVARIANT,
                format!("not a `gs://`, `s3://`, `az://` or `file://` bucket/path URI: {uri}"),
            )
        })?;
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

/// The URI scheme the load layer writes for a destination's parts: `gs`, `s3`, `az` or `file`.
pub(crate) fn uri_scheme(t: crate::config::DestinationType) -> &'static str {
    match t {
        crate::config::DestinationType::S3 => "s3",
        crate::config::DestinationType::Azure => "az",
        crate::config::DestinationType::Local => "file",
        crate::config::DestinationType::Gcs | crate::config::DestinationType::Stdout => "gs",
    }
}

/// The scheme of a load URI (`gs` for `gs://b/k`).
pub fn scheme_of(uri: &str) -> &str {
    uri.split("://").next().unwrap_or("gs")
}

/// Open the one [`GcsStore`] a load reuses for reconcile, URI listing, and post-gate cleanup.
#[allow(private_interfaces)]
pub fn open_store(dest: &crate::config::DestinationConfig) -> Result<GcsStore> {
    GcsStore::new(dest)
}

#[cfg(test)]
mod ask_within_tests {
    use crate::load::{Ask, ask_within, plan};
    use std::sync::Arc;

    /// A check whose thread died says so; only a check that ran out of time names the budget.
    #[test]
    fn a_dead_check_is_not_reported_as_a_slow_warehouse() {
        let budget = std::time::Duration::from_secs(20);
        let target = plan::LoadTarget::Bigquery {
            project: "p".into(),
            dataset: "d".into(),
        };
        let ambient = crate::config::DestinationCredential::Ambient;
        let dead: Arc<dyn Ask> = Arc::new(|_, _| std::panic::resume_unwind(Box::new("gone")));
        let e = ask_within(budget, budget, &dead, &target, &ambient)
            .err()
            .unwrap();
        crate::error::assert_coded(&e, "RIVET_INTERNAL_LOAD_INVARIANT", 6);
        assert!(
            e.to_string().contains("stopped before it had an answer"),
            "{e}"
        );
        let slow: Arc<dyn Ask> = Arc::new(|_, _| {
            std::thread::sleep(std::time::Duration::from_secs(5));
            Ok(None)
        });
        let e = ask_within(
            std::time::Duration::from_millis(50),
            budget,
            &slow,
            &target,
            &ambient,
        )
        .err()
        .unwrap();
        assert!(
            e.to_string().contains("no answer within the 20 s budget"),
            "{e}"
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::load::{elsewhere_reason, rows_added};

    /// The one server a table is known on is named in the command to run; of several the operator picks.
    #[test]
    fn the_command_names_the_one_server_the_table_is_known_on() {
        let said = |known: &[&str]| {
            let known: Vec<String> = known.iter().map(ToString::to_string).collect();
            elsewhere_reason(&known, "ch-c")
        };
        let one = said(&["ch-a"]);
        assert!(one.contains("--from ch-a --to ch-c`"), "{one}");
        let two = said(&["ch-a", "ch-b"]);
        assert!(two.contains("on the server `ch-a`, `ch-b`"), "{two}");
        assert!(two.contains("--from <the one that moved> --to"), "{two}");
    }

    /// The rows a load added are the difference of the two counts, and a table that shrank is refused, not read as zero rows.
    #[test]
    fn a_table_that_shrank_under_the_load_is_refused() {
        assert_eq!(rows_added("t__changes", 3, 10).unwrap(), 7);
        assert_eq!(rows_added("t__changes", 3, 3).unwrap(), 0);
        let err = rows_added("t__changes", 10, 4).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_LOAD_COUNT_MISMATCH", 3);
        let text = format!("{err:#}");
        assert!(text.contains("`t__changes` held 10 rows"), "{text}");
    }
}
