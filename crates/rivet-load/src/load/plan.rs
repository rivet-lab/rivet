//! Config-driven load planning — derive a BigQuery load (native schema, table, partition, source URIs) from a rivet export config, so a client never hand-types column types.

use crate::config::capability::EngineCapabilities as _;
use crate::load::target;
use crate::load::target::{Targets, Warehouse};
use crate::types::target::{TargetColumnSpec, TargetType};
use anyhow::{Context, OrCode as _, Result};

use crate::config::load::HOURLY_LIFETIME_DAYS;
use crate::config::load::MAX_TABLE_PARTITIONS;
pub use crate::config::load::{
    Granularity, KeyColumns, LoadSection, LoadTarget, PartitionForm, PartitionSpec,
};
pub(crate) use crate::load_settings::RecordedKeys;
pub use crate::load_settings::{
    CdcLayout, LoadMode, load_mode_of, resolved_deleted_flag, resolved_layout, resolved_partition,
};
pub(crate) use crate::load_settings::{cdc_layout, overlay};

/// A resolved `partition:`: what the table is partitioned on, the expression that creates it, and its options.
#[derive(Debug, Clone, PartialEq)]
pub struct TablePartition {
    pub key: PartitionKey,
    /// The warehouse's `PARTITION BY` expression (BigQuery) or clustering expression (Snowflake).
    pub expr: String,
    pub expiration_days: Option<u32>,
    pub require_filter: bool,
}

/// What a table is partitioned on, as the warehouse records it.
#[derive(Debug, Clone, PartialEq)]
pub enum PartitionKey {
    /// A time column at a granularity; `column: None` is the load (ingestion) time.
    Time {
        column: Option<String>,
        granularity: Granularity,
    },
    Range {
        column: String,
        start: i64,
        end: i64,
        interval: i64,
    },
}

impl PartitionKey {
    /// The partition column, when the key is one.
    pub fn column(&self) -> Option<&str> {
        match self {
            PartitionKey::Time { column, .. } => column.as_deref(),
            PartitionKey::Range { column, .. } => Some(column),
        }
    }

    /// Whether the key is a load date: the load time, or rivet's extraction stamp `_rivet_exported_at`, which every row of a run shares.
    pub fn is_load_date(&self) -> bool {
        match self {
            PartitionKey::Time { column: None, .. } => true,
            PartitionKey::Time {
                column: Some(c), ..
            } => c == crate::enrich::COL_EXPORTED_AT,
            PartitionKey::Range { .. } => false,
        }
    }

    /// Whether partitions of this key can expire: BigQuery has no expiry for integer ranges.
    pub fn takes_expiry(&self) -> bool {
        !matches!(self, PartitionKey::Range { .. })
    }

    /// `` `ts` by day ``, `load time by hour`, `` `n` in steps of 10 from 0 to 1000 ``.
    pub fn describe(&self) -> String {
        match self {
            PartitionKey::Time {
                column: Some(c),
                granularity,
            } => format!("`{c}` by {}", granularity.as_str()),
            PartitionKey::Time {
                column: None,
                granularity,
            } => format!("load time by {}", granularity.as_str()),
            PartitionKey::Range {
                column,
                start,
                end,
                interval,
            } => format!("`{column}` in steps of {interval} from {start} to {end}"),
        }
    }

    /// The same column (case-insensitively) at the same granularity or range.
    pub fn same_as(&self, other: &PartitionKey) -> bool {
        let same_col = |a: &Option<String>, b: &Option<String>| match (a, b) {
            (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
            (None, None) => true,
            _ => false,
        };
        match (self, other) {
            (
                PartitionKey::Time {
                    column: a,
                    granularity: ga,
                },
                PartitionKey::Time {
                    column: b,
                    granularity: gb,
                },
            ) => same_col(a, b) && ga == gb,
            (
                PartitionKey::Range {
                    column: a,
                    start: sa,
                    end: ea,
                    interval: ia,
                },
                PartitionKey::Range {
                    column: b,
                    start: sb,
                    end: eb,
                    interval: ib,
                },
            ) => a.eq_ignore_ascii_case(b) && sa == sb && ea == eb && ia == ib,
            _ => false,
        }
    }
}

/// The warehouse table name for a source table, with the schema qualifier folded
/// into it rather than left as a dot.
///
/// The loaders build a fully-qualified name as `{project}.{dataset}.{table}`, so
/// a schema-qualified source table produced FOUR segments and the warehouse read
/// the extra one as part of the dataset:
///
/// ```text
/// table: public.orders  ->  rivet-data-tool.rivet_e2e.public.orders
/// Not found: Dataset rivet-data-tool:rivet_e2e.public
/// ```
///
/// A hard failure with a message that blames a dataset the operator never named.
///
/// Folded to `public_orders`, not truncated to `orders`: two schemas that both
/// have `orders` are a normal arrangement, and collapsing them onto one warehouse
/// table would turn a loud failure into a silent overwrite — the trade this
/// codebase keeps refusing to make. Bare names are untouched, so nothing that
/// works today changes.
pub fn warehouse_table_name(table: &str, export_name: &str) -> String {
    if !table.contains('.') {
        return table.to_string();
    }
    let folded = folded_table(table);
    log::info!(
        target: "rivet::load::plan", "export '{export_name}': source table `{table}` is schema-qualified; the warehouse table \
         is `{folded}` (a dot would be read as part of the dataset name)"
    );
    folded
}

/// A source table's warehouse name: a schema-qualifying dot folded to `_`.
fn folded_table(table: &str) -> String {
    table.replace('.', "_")
}

/// The source table an export's unit reads: the unit, else the export's `table:`, else its name.
fn source_table_of(export: &crate::config::ExportConfig, unit: Option<&str>) -> String {
    unit.map(str::to_string)
        .or_else(|| export.table.clone())
        .unwrap_or_else(|| export.name.clone())
}

/// Which of a config's tables `rivet load` / `rivet compact` takes.
#[derive(Debug, Clone, Default)]
pub struct Selection {
    pub export: Option<String>,
    pub table: Option<String>,
}

impl Selection {
    /// Whether the table `table` of export `export` is taken.
    pub fn keeps(&self, export: &str, table: &str) -> bool {
        self.export.as_deref().is_none_or(|e| e == export)
            && self.table.as_deref().is_none_or(|t| t == table)
    }

    /// Refuse a selection that names no export or no table of `cfg`, listing what it could name.
    pub fn check(&self, cfg: &crate::config::Config) -> Result<()> {
        let declared = crate::config::declared_exports(cfg, None)?;
        let loadable: Vec<&crate::config::ExportConfig> = declared.iter().collect();
        if let Some(name) = self.export.as_deref()
            && !loadable.iter().any(|e| e.name == name)
        {
            let mut known: Vec<&str> = loadable.iter().map(|e| e.name.as_str()).collect();
            known.sort_unstable();
            crate::rivet_bail!(
                crate::error::codes::CLI_EXPORT_UNKNOWN,
                "export '{name}' is not loaded by this config.\n  Loaded exports: {}",
                list_or_none(&known)
            );
        }
        let Some(table) = self.table.as_deref() else {
            return Ok(());
        };
        let mut tables: Vec<String> = loadable
            .iter()
            .filter(|e| self.export.as_deref().is_none_or(|n| n == e.name))
            .flat_map(|e| {
                units_of(e)
                    .into_iter()
                    .map(|u| folded_table(&source_table_of(e, u.as_deref())))
            })
            .collect();
        if tables.iter().any(|t| t == table) {
            return Ok(());
        }
        tables.sort_unstable();
        tables.dedup();
        let known: Vec<&str> = tables.iter().map(String::as_str).collect();
        crate::rivet_bail!(
            crate::error::codes::CLI_TABLE_UNKNOWN,
            "table '{table}' is not loaded by {}.\n  Loaded tables: {}",
            self.export
                .as_deref()
                .map_or("this config".to_string(), |e| format!("export '{e}'")),
            list_or_none(&known)
        );
    }
}

/// The names joined for a refusal, or `(none)`.
pub fn list_or_none(names: &[&str]) -> String {
    if names.is_empty() {
        "(none)".to_string()
    } else {
        names.join(", ")
    }
}

/// The units an export loads: each table of a multiplex `tables:` list, else the export itself.
pub fn units_of(export: &crate::config::ExportConfig) -> Vec<Option<String>> {
    match export.multiplex_tables() {
        Some(tables) => tables.iter().cloned().map(Some).collect(),
        None => vec![None],
    }
}

/// What a rivet config resolves to for a BigQuery load.
#[derive(Debug, Clone)]
pub struct LoadPlan {
    /// The declared export NAME (config `name:`), distinct from the warehouse `table`.
    pub export_name: String,
    /// The captured source table for a multiplex `tables:` export, `None` for a single-relation one.
    pub unit: Option<String>,
    /// The source the export reads (`SourceConfig::state_key`), the third part of a load spec's key.
    pub source_key: String,
    pub table: String,
    /// The resolved `load.partition` of the table the load writes.
    pub partition: Option<TablePartition>,
    pub specs: Vec<TargetColumnSpec>,
    /// `gs://bucket/base/` — the destination prefix up to the `{partition}` token, i.e.
    pub gcs_prefix: String,
    /// The export's GCS destination (bucket + auth).
    pub destination: crate::config::DestinationConfig,
    /// The `load:` target from the same config.
    pub load: LoadSection,
    /// The export's mode → the load strategy (see [`LoadMode`]).
    pub mode: LoadMode,
    /// The incremental cursor column (from `cursor_column:`) — the dedup view's latest-per-PK ordering key.
    pub cursor_column: Option<String>,
    /// Whether each run continues past the last key (`plan::build::continued_key`), so carries only new keys.
    pub continued_key: bool,
    /// The resolved dedup key: the configured `pk`, or the recorded source key for `auto`.
    pub pk: Vec<String>,
    /// The clustering of the table the load writes.
    pub clustering: Clustering,
    /// The run this plan was typed from and the newest `finished_at` the pin listed.
    pub pinned_run: Option<(String, String)>,
    /// Where a CDC table's baseline lives (see [`CdcLayout`]); `LogAndView` for every non-CDC mode.
    pub layout: CdcLayout,
    /// Whether the base carries `__is_deleted`.
    pub deleted_flag: bool,
    /// Columns whose Parquet name has Cyrillic look-alikes, as (file name, warehouse name).
    pub renames: Vec<Rename>,
    /// One warning per renamed column, naming the fix to run on the source.
    pub rename_warnings: Vec<String>,
    /// Why this table cannot load, found at plan time; the table fails alone, the others still load.
    pub refusal: Option<String>,
    /// How each column lands against what a load key or order needs of it.
    pub landings: Vec<crate::key_admission::ColumnLanding>,
    /// Whether the source declares the type of each column (`EngineTypes::declares_types`).
    pub declares_types: bool,
    /// The target choice the bin assembled, for the warehouse and the loader this plan's target names.
    pub targets: std::sync::Arc<dyn Targets>,
}

impl LoadPlan {
    /// The warehouse this table loads into.
    pub fn warehouse(&self) -> &'static dyn Warehouse {
        self.targets.warehouse_of(&self.load.target)
    }

    /// This table's plan-time refusal, as its own error.
    pub fn refused(&self) -> Result<()> {
        if let Some(why) = &self.refusal {
            crate::rivet_bail!(crate::error::codes::LOAD_LOOKALIKE_COLUMN, "{why}");
        }
        crate::load::admit_table_name(&self.table)?;
        if seeded!(
            "reserved-column-checked-on-the-unpinned-plan-only",
            false,
            true
        ) {
            self.reserved_column_refusal()?;
        }
        crate::load::admit_column_names(&self.table, &self.specs)?;
        self.refuse_case_twins()?;
        crate::key_admission::admit_load_keys(
            &self.export_name,
            self.mode,
            self.cursor_column.as_deref(),
            &self.pk,
            &self.landings,
        )
    }

    /// The first two columns whose names differ only by letter case.
    fn case_twins(&self) -> Option<(&str, &str)> {
        let mut seen = std::collections::HashMap::new();
        self.specs.iter().find_map(|s| {
            let name = s.column_name.as_str();
            let twin = seen.insert(name.to_lowercase(), name)?;
            Some((twin, name))
        })
    }

    /// Refuses two columns a warehouse that ignores letter case takes for one.
    fn refuse_case_twins(&self) -> Result<()> {
        let warehouse = self.targets.warehouse_of(&self.load.target);
        if let (Some((a, b)), target::CaseTwins::OneColumn) =
            (self.case_twins(), warehouse.case_twins())
            && seeded!("load-admits-case-twins-as-two-columns", false, true)
        {
            crate::rivet_bail!(
                crate::error::codes::LOAD_IDENTIFIER_UNSAFE,
                "cannot load `{}`: columns `{a}` and `{b}` differ only by letter case, and {} takes \
                 them for one. Rename one of them in the source, or alias it in the export's `query:` \
                 (a CDC export has no query to alias it in)",
                self.table,
                warehouse.label()
            );
        }
        Ok(())
    }

    /// Warns of two columns the table holds and some of its readers mix up.
    fn warn_of_case_twins(&self) {
        let warehouse = self.targets.warehouse_of(&self.load.target);
        if let (Some((a, b)), target::CaseTwins::HeldNotRead(readers)) =
            (self.case_twins(), warehouse.case_twins())
        {
            log::warn!(
                "export '{}': columns `{a}` and `{b}` differ only by letter case. The table holds both, \
                 but not every reader of {} tells them apart: {readers}. Rename one of them in the source, or alias it in the export's `query:` \
                 (a CDC export has no query to alias it in)",
                self.export_name,
                warehouse.label()
            );
        }
    }

    /// Refuses a source column named like one rivet owns in a delta load's changelog and base tables.
    fn reserved_column_refusal(&self) -> Result<()> {
        if matches!(self.mode, LoadMode::Full) {
            return Ok(());
        }
        match self
            .specs
            .iter()
            .find(|s| crate::load::cdc::is_reserved_column(&s.column_name))
        {
            Some(s) => crate::rivet_bail!(
                crate::error::codes::LOAD_RESERVED_COLUMN,
                "export `{}`: the source has a column named `{}`, which is a name rivet OWNS in \
                 a `{}` load's changelog and base tables. Its values would not survive the merge \
                 (and `__is_deleted` would switch on soft-delete semantics for rows the source \
                 controls). Rename or exclude the column in the export's query, or load this \
                 table with `mode: full`, where rivet builds no such columns.",
                self.export_name,
                s.column_name,
                self.mode.ledger_str(),
            ),
            None => Ok(()),
        }
    }

    /// The spec's column names as the Parquet carries them, before any look-alike rename.
    pub fn file_column_names(&self) -> Vec<String> {
        self.specs
            .iter()
            .map(|s| file_name(&self.renames, &s.column_name).to_string())
            .collect()
    }
}

/// The clustering columns of the table a load writes, and where they came from.
#[derive(Debug, Clone, PartialEq)]
pub enum Clustering {
    /// Resolved from `cluster_by: auto` — the recorded source key, or nothing.
    Auto(Vec<String>),
    /// Written in the config: a column list, or `none`.
    Written(Vec<String>),
}

impl Clustering {
    pub fn columns(&self) -> &[String] {
        match self {
            Clustering::Auto(c) | Clustering::Written(c) => c,
        }
    }

    /// Whether the config wrote the clustering rather than leaving it at `auto`.
    pub fn is_written(&self) -> bool {
        matches!(self, Clustering::Written(_))
    }
}

/// Resolve a rivet config into **one [`LoadPlan`] per export**.
pub fn resolve_load_prefix(
    dest: &crate::config::DestinationConfig,
    export_name: &str,
    bucket: &str,
) -> Result<String> {
    let (_, raw_prefix) = dest.bucket_and_prefix();
    let raw_base = raw_prefix.split("{partition}").next().unwrap_or(raw_prefix);
    if raw_base.contains("{date}") {
        crate::rivet_bail!(
            crate::error::codes::LOAD_STAGING_PREFIX_INVALID,
            "export `{}`: destination.prefix `{}` puts a day-specific `{{date}}` in the load base. \
             `rivet load` lists the LOAD-day prefix, so an export written on a different day (a \
             nightly export + an after-midnight load) lands under a different, EMPTY prefix and is \
             silently reported 'up to date'. Remove `{{date}}` from the load base, or place it \
             BELOW `{{partition}}` so the load can list a stable prefix.",
            export_name,
            raw_base
        );
    }
    let ctx = crate::destination::placeholder::PlaceholderContext::for_today(export_name);
    let expanded = crate::destination::placeholder::expand_destination(dest.clone(), &ctx);
    let (_, prefix) = expanded.bucket_and_prefix();
    let base = prefix.split("{partition}").next().unwrap_or(prefix);
    if base.contains('{') {
        crate::rivet_bail!(
            crate::error::codes::LOAD_STAGING_PREFIX_INVALID,
            "export `{}`: load prefix `{}` still has an unresolved placeholder after expansion — \
             `rivet load` cannot reconstruct which run's output to load (a `{{run_id}}` prefix is \
             run-specific). Drop the run-specific token from `destination.prefix`, or run \
             `rivet load` from the context that wrote the export.",
            export_name,
            base
        );
    }
    Ok(format!(
        "{}://{bucket}/{base}",
        crate::load::uri_scheme(dest.destination_type)
    ))
}

/// The load prefix of ONE table of a multiplex `tables:` CDC stream, given the export's resolved base prefix.
pub fn table_load_prefix(base_uri: &str, table: &str) -> Result<String> {
    let (bucket, base) = crate::load::split_object_uri(base_uri)?;
    let sub = crate::destination::dest_for_table(
        &crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Gcs,
            prefix: Some(base.to_string()),
            ..Default::default()
        },
        table,
    );
    Ok(format!(
        "{}://{bucket}/{}",
        crate::load::scheme_of(base_uri),
        sub.prefix.unwrap_or_default()
    ))
}

/// The export target the `load:` block names.
fn named_target(
    load: &crate::config::load::LoadSection,
) -> Result<crate::types::target::ExportTarget> {
    let name = load.target.name();
    crate::types::target::ExportTarget::parse(name).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            format!("unknown load target `{name}`"),
        )
    })
}

/// What a config without a `load:` block is told.
const NO_LOAD_BLOCK: &str = "config has no top-level `load:` block — add `load: { target, ... }` \
                             to load into a warehouse";

/// The config's top-level `load:` block, or `RIVET_LOAD_BLOCK_MISSING` (exit 1) when it has none.
pub(crate) fn load_block(cfg: &crate::config::Config) -> Result<crate::config::load::LoadSection> {
    match cfg.load.clone() {
        Some(load) => Ok(load),
        None => Err(seeded!(
            "load-block-missing-uncoded",
            crate::seeded::uncoded(NO_LOAD_BLOCK),
            crate::error::coded(crate::error::codes::LOAD_BLOCK_MISSING, NO_LOAD_BLOCK)
        )),
    }
}

pub fn plan_loads(
    config_path: &str,
    selection: &Selection,
    targets: &std::sync::Arc<dyn Targets>,
) -> Result<Vec<LoadPlan>> {
    let cfg = crate::config::Config::load(config_path).context("parsing rivet config")?;
    if cfg.exports.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_NO_EXPORTS,
            "config has no exports"
        );
    }
    selection.check(&cfg)?;

    let load = load_block(&cfg)?;

    let target = named_target(&load)?;
    let state = crate::state::StateStore::open(config_path)
        .context("opening the state DB, which holds the column types `rivet run` recorded")?;
    let keep = |e: &crate::config::ExportConfig, unit: Option<&str>| {
        selection.keeps(&e.name, &folded_table(&source_table_of(e, unit)))
    };
    let (reports, keys) = crate::type_report::load_type_reports(&cfg, &state, target, &keep)?;

    let mut plans = build_plans_keyed(&cfg, &load, reports, &keys, SpecFit::Deferred, targets)?;
    refuse_writing_over_an_unselected_target(&cfg, &plans)?;
    for plan in &mut plans {
        plan.source_key = state.load_specs().spec_source(
            cfg.source.try_state_key().ok(),
            &plan.export_name,
            plan.unit.as_deref(),
        )?;
    }
    Ok(plans)
}

/// The column an incremental load's view orders by: the continued key, else the export's cursor.
fn load_cursor_column<'a>(
    config: &'a crate::config::Config,
    export: &'a crate::config::ExportConfig,
) -> Option<&'a str> {
    crate::load_settings::continued_key(config, export).or(export.cursor_column.as_deref())
}

/// Whether the BASE table this export lands carries `__is_deleted` as data.
pub fn base_carries_delete_flag(base_and_buffer: bool, deleted_flag: bool) -> bool {
    base_and_buffer && deleted_flag
}

/// Whether a plan's `pk` / `cluster_by` / `partition` must name columns of the spec it is built from now, or may be checked later against the pinned run's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpecFit {
    Strict,
    Deferred,
}

const NOT_A_COLUMN: &str = "is not a column of the export";

/// The strict fit check a deferred plan still owes.
pub fn check_spec_fit(plan: &LoadPlan) -> Result<()> {
    if seeded!(
        "reserved-column-checked-on-the-unpinned-plan-only",
        true,
        false
    ) {
        plan.reserved_column_refusal()?;
    }
    let has = |c: &str| plan.specs.iter().any(|s| s.column_name == c);
    if let Some(m) = plan.pk.iter().find(|c| !has(c)) {
        crate::rivet_bail!(
            crate::error::codes::LOAD_KEY_COLUMN_INVALID,
            "export `{}`: primary-key column `{m}` {NOT_A_COLUMN} — the dedup view partitions \
             by it. fix `pk` in the export's `load:` block",
            plan.export_name
        );
    }
    if let Some(m) = plan.clustering.columns().iter().find(|c| !has(c)) {
        crate::rivet_bail!(
            crate::error::codes::LOAD_KEY_COLUMN_INVALID,
            "export `{}`: `cluster_by` column `{m}` {NOT_A_COLUMN}",
            plan.export_name
        );
    }
    resolve_partition(
        &plan.export_name,
        &plan.load,
        plan.mode,
        &plan.specs,
        SpecFit::Strict,
        plan.targets.as_ref(),
    )?;
    Ok(())
}

/// The meta columns an export adds to its rows, typed for the load target and appended to `specs`.
fn push_meta_columns(
    export: &crate::config::ExportConfig,
    load: &LoadSection,
    specs: &mut Vec<TargetColumnSpec>,
) -> Result<()> {
    let mut meta_specs: Vec<(&str, crate::types::RivetType)> = Vec::new();
    if export.meta_columns.exported_at {
        meta_specs.push((
            crate::enrich::COL_EXPORTED_AT,
            crate::types::RivetType::Timestamp {
                unit: crate::types::TimeUnit::Microsecond,
                timezone: Some("UTC".into()),
            },
        ));
    }
    if export.meta_columns.row_hash.enabled() {
        meta_specs.push((crate::enrich::COL_ROW_HASH, crate::types::RivetType::Int64));
    }
    if !meta_specs.is_empty() {
        let target = named_target(load)?;
        for (name, rivet_type) in &meta_specs {
            specs.push(target.resolve_column(crate::types::target::TargetInput {
                column_name: name,
                rivet_type,
                arrow_type: None,
                fidelity: crate::types::TypeFidelity::Exact,
            }));
        }
    }
    Ok(())
}

/// The target column of one resolved column of `export`.
fn spec_of(
    export: &str,
    load: &LoadSection,
    c: crate::type_report::TypeReportRow,
) -> Result<TargetColumnSpec> {
    let (Some(target_type), Some(status)) = (c.target_type, c.target_status) else {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "export `{export}` column `{}`: the type resolver returned no {} type — \
             refusing to guess one",
            c.column,
            load.target.name()
        );
    };
    Ok(TargetColumnSpec {
        column_name: c.column,
        autoload_type: c.autoload_type.unwrap_or_else(|| target_type.clone()),
        target_type,
        status,
        note: c.target_note,
        cast_sql: c.cast_sql,
        fill: None,
        read_from: None,
    })
}

/// The export of `cfg` whose name a report or a plan `recorded`.
fn recorded_export<'c>(
    cfg: &'c crate::config::Config,
    recorded: &str,
) -> Result<&'c crate::config::ExportConfig> {
    let found = cfg.exports.iter().find(|e| e.name == recorded);
    found.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            format!("export `{recorded}` not found in config"),
        )
    })
}

/// The bucket the load reads the files of export `name` from.
fn bucket_of<'d>(dest: &'d crate::config::DestinationConfig, name: &str) -> Result<&'d str> {
    dest.bucket_and_prefix().0.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_DESTINATION_SETTING_MISSING,
            format!(
                "export `{name}` has no destination `bucket` — set the bucket (or Azure container) \
                 the load reads from"
            ),
        )
    })
}

/// Refuse an export staged where the warehouse does not read.
fn refuse_unreadable_destination(
    warehouse: &dyn Warehouse,
    load: &LoadSection,
    export: &crate::config::ExportConfig,
) -> Result<()> {
    let dest = &export.destination;
    if !warehouse.reads_from(dest.destination_type) {
        crate::rivet_bail!(
            crate::error::codes::LOAD_DESTINATION_TYPE_UNSUPPORTED,
            "export `{}` has `load:` but its destination is `type: {}` — a {} load \
             reads {}",
            export.name,
            dest.destination_type.label(),
            load.target.name(),
            warehouse.readable_destinations()
        );
    }
    Ok(())
}

/// Say that a `mode: time_window` load overwrites its table.
fn note_time_window(export: &crate::config::ExportConfig) {
    if matches!(export.mode, crate::config::ExportMode::TimeWindow) {
        eprintln!(
            "  note: export `{}` is mode: time_window — each load OVERWRITES the \
             warehouse table with the current window; rows older than the window \
             are dropped from the warehouse (append-history needs mode: \
             incremental).",
            export.name
        );
    }
}

/// The [`LoadPlan`] of one export's type report.
fn build_plan_of(
    cfg: &crate::config::Config,
    load: &LoadSection,
    report: crate::type_report::ExportTypeReport,
    keys: &RecordedKeys,
    fit: SpecFit,
    targets: &std::sync::Arc<dyn Targets>,
) -> Result<LoadPlan> {
    let unit = report.table.clone();
    let export = recorded_export(cfg, &report.export)?;
    let source_table = source_table_of(export, report.table.as_deref());
    let table = warehouse_table_name(&source_table, &export.name);

    let dest = &export.destination;
    let warehouse = targets.warehouse_of(&load.target);
    refuse_unreadable_destination(warehouse, load, export)?;
    let bucket = bucket_of(dest, &export.name)?;
    let base_prefix = resolve_load_prefix(dest, &export.name, bucket)?;
    let gcs_prefix = match &report.table {
        Some(t) => table_load_prefix(&base_prefix, t)?,
        None => base_prefix,
    };

    let landings = crate::key_admission::landings(&report.columns);
    let mut specs: Vec<TargetColumnSpec> = report
        .columns
        .into_iter()
        .map(|c| spec_of(&export.name, load, c))
        .collect::<Result<_>>()?;

    let source_table = unit.as_deref().or(export.table.as_deref());
    let fold = fold_lookalike_columns(&export.name, warehouse, &mut specs, |file, latin| {
        rename_note(cfg.source.source_type, export, source_table, (file, latin))
    });
    let mut refusal = fold.as_ref().err().map(|e| format!("{e:#}"));
    let (renames, rename_warnings) = fold.unwrap_or_default();

    push_meta_columns(export, load, &mut specs)?;

    let mode = load_mode_of(cfg, export);
    note_time_window(export);
    let eff_load = overlay(load, export, unit.as_deref());
    let recorded_pk: Option<Vec<String>> = keys
        .get(&(export.name.clone(), unit))
        .map(|k| k.iter().map(|c| folded(c)).collect());
    let (pk, mut cluster_by) = resolve_keys(
        &export.name,
        &eff_load,
        recorded_pk.as_deref(),
        &specs,
        fit,
        targets.as_ref(),
    )?;
    let mut rename_warnings = rename_warnings;
    if matches!(eff_load.cluster_by, KeyColumns::Auto) {
        for col in unclustered_renames(&mut cluster_by, &renames) {
            rename_warnings.push(format!(
                "  note: export `{}`: `{col}` is left out of the automatic clustering — \
                 a renamed column cannot shape the staging table the rename goes through",
                export.name
            ));
        }
    }
    let partition =
        resolve_partition(&export.name, &eff_load, mode, &specs, fit, targets.as_ref())?;
    refusal = refusal.or_else(|| {
        refuse_renamed_shape_column(&export.name, &renames, partition.as_ref(), &cluster_by)
            .err()
            .map(|e| format!("{e:#}"))
    });
    let clustering = match eff_load.cluster_by {
        KeyColumns::Auto => Clustering::Auto(cluster_by),
        KeyColumns::None | KeyColumns::Columns(_) => Clustering::Written(cluster_by),
    };
    Ok(LoadPlan {
        export_name: export.name.clone(),
        unit: report.table.clone(),
        source_key: cfg.source.state_key(),
        table,
        partition,
        specs,
        gcs_prefix,
        destination: export.destination.clone(),
        layout: cdc_layout(
            export,
            mode,
            eff_load.layout,
            eff_load.target.base_support(),
        ),
        deleted_flag: eff_load
            .deleted_flag
            .unwrap_or(matches!(mode, LoadMode::Cdc)),
        load: eff_load,
        mode,
        cursor_column: load_cursor_column(cfg, export).map(folded),
        continued_key: crate::load_settings::continued_key(cfg, export).is_some(),
        pk,
        clustering,
        pinned_run: None,
        renames,
        rename_warnings,
        refusal,
        landings,
        declares_types: true,
        targets: targets.clone(),
    })
}

/// The **pure core** of [`plan_loads`]: map the resolver's type reports onto one [`LoadPlan`] per export, given the config and the shared `load:` section.
pub fn build_plans_keyed(
    cfg: &crate::config::Config,
    load: &LoadSection,
    reports: Vec<crate::type_report::ExportTypeReport>,
    keys: &RecordedKeys,
    fit: SpecFit,
    targets: &std::sync::Arc<dyn Targets>,
) -> Result<Vec<LoadPlan>> {
    let mut plans = Vec::with_capacity(reports.len());
    for report in reports {
        plans.push(build_plan_of(cfg, load, report, keys, fit, targets)?);
    }
    let tables: Vec<_> = plans.iter().map(|p| (p.table.as_str(), p.mode)).collect();
    reject_duplicate_target_tables(targets.warehouse_of(&load.target), &tables)?;
    Ok(plans)
}

/// Refuses a config whose load the columns in `reports` already decide against, with the load's own refusal.
pub fn admit_load_shape(
    cfg: &crate::config::Config,
    load: &LoadSection,
    reports: Vec<crate::type_report::ExportTypeReport>,
    keys: &RecordedKeys,
    targets: &std::sync::Arc<dyn Targets>,
) -> Result<()> {
    build_plans_keyed(cfg, load, reports, keys, SpecFit::Strict, targets)?
        .iter()
        .try_for_each(|plan| {
            plan.refused()?;
            plan.warn_of_case_twins();
            crate::load::admit_column_types(&plan.table, &plan.specs)
        })
}

/// A column's (Parquet name, warehouse name).
pub type Rename = (String, String);

/// The Parquet name of warehouse column `column`.
pub fn file_name<'a>(renames: &'a [Rename], column: &'a str) -> &'a str {
    renames
        .iter()
        .find(|(_, latin)| latin == column)
        .map_or(column, |(file, _)| file.as_str())
}

/// `name` with its Cyrillic look-alikes made Latin, or unchanged when no fold applies.
pub(crate) fn folded(name: &str) -> String {
    crate::load::latin_fold(name).unwrap_or_else(|| name.to_string())
}

/// Columns an older run spelled so that BigQuery (case-blind) cannot match them to the pinned run's, though they fold to one name, as (older, pinned).
pub fn lookalike_spelling_changes(pinned: &[&str], older: &[&str]) -> Vec<(String, String)> {
    let same = |a: &str, b: &str| a.to_lowercase() == b.to_lowercase();
    older
        .iter()
        .filter(|o| !pinned.iter().any(|p| same(p, o)))
        .filter_map(|o| {
            let f = folded(o);
            pinned
                .iter()
                .find(|p| same(&folded(p), &f))
                .map(|p| (o.to_string(), p.to_string()))
        })
        .collect()
}

/// Renames each column whose Cyrillic look-alikes fold to a plain identifier, warning once per column.
pub fn fold_lookalike_columns(
    export: &str,
    warehouse: &dyn Warehouse,
    specs: &mut [TargetColumnSpec],
    action: impl Fn(&str, &str) -> String,
) -> Result<(Vec<Rename>, Vec<String>)> {
    let mut renames = Vec::new();
    for spec in specs.iter_mut() {
        if let Some(latin) = crate::load::latin_fold(&spec.column_name) {
            renames.push((
                std::mem::replace(&mut spec.column_name, latin.clone()),
                latin,
            ));
        }
    }
    if renames.is_empty() {
        return Ok((renames, Vec::new()));
    }
    if !warehouse.renames_lookalikes() {
        crate::rivet_bail!(
            crate::error::codes::LOAD_LOOKALIKE_COLUMN,
            "export `{export}`: column(s) {} have Cyrillic look-alike letters; only a BigQuery \
             load renames them — rename them in the source",
            renames
                .iter()
                .map(|(f, _)| format!("`{f}`"))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    for (file, latin) in &renames {
        let clash = specs
            .iter()
            .filter(|s| s.column_name.eq_ignore_ascii_case(latin))
            .count();
        if clash > 1 {
            crate::rivet_bail!(
                crate::error::codes::LOAD_LOOKALIKE_COLUMN,
                "export `{export}`: column `{file}` has Cyrillic look-alike letters and would load \
                 as `{latin}`, which another column already is — rename one of them in the source"
            );
        }
    }
    let warnings = renames
        .iter()
        .map(|(file, latin)| {
            format!(
                "  warning: export `{export}`: column `{file}` has Cyrillic look-alike letters — it \
                 loads as `{latin}`. Fix it at the source once every run already exported is loaded: {}",
                action(file, latin)
            )
        })
        .collect();
    Ok((renames, warnings))
}

/// The export's own config keys that name `file` and must be renamed with it; empty when none do.
fn config_keys_note(export: &crate::config::ExportConfig, file: &str) -> String {
    let mut keys: Vec<&str> = [
        ("cursor_column", export.cursor_column.as_deref()),
        ("chunk_column", export.chunk_column.as_deref()),
        ("chunk_by_key", export.chunk_key_lead()),
    ]
    .into_iter()
    .filter(|(_, v)| *v == Some(file))
    .map(|(k, _)| k)
    .collect();
    if export.columns.contains_key(file) {
        keys.push("columns");
    }
    if keys.is_empty() {
        return String::new();
    }
    format!(
        " — and rename it in the export's {} in the same edit, or the next `rivet run` fails",
        keys.iter()
            .map(|k| format!("`{k}:`"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// The rename to run on the source, then the config keys that name the column and must follow it.
fn rename_note(
    source: crate::config::SourceType,
    export: &crate::config::ExportConfig,
    table: Option<&str>,
    (file, latin): (&str, &str),
) -> String {
    let recovery = crate::source::cdc::checkpoint_identity::RECOVER;
    source.rename_column_remedy(table, file, latin, recovery) + &config_keys_note(export, file)
}

/// Drops renamed columns from an automatic clustering, returning the ones dropped.
fn unclustered_renames(cluster_by: &mut Vec<String>, renames: &[Rename]) -> Vec<String> {
    let (dropped, kept) = std::mem::take(cluster_by)
        .into_iter()
        .partition(|c| renames.iter().any(|(_, latin)| latin == c));
    *cluster_by = kept;
    dropped
}

/// Refuses a partition or cluster column that is itself renamed.
pub fn refuse_renamed_shape_column(
    export: &str,
    renames: &[(String, String)],
    partition: Option<&TablePartition>,
    cluster_by: &[String],
) -> Result<()> {
    let shaped = partition
        .and_then(|p| p.key.column())
        .into_iter()
        .chain(cluster_by.iter().map(String::as_str));
    for col in shaped {
        if let Some((file, _)) = renames.iter().find(|(_, latin)| latin == col) {
            crate::rivet_bail!(
                crate::error::codes::LOAD_LOOKALIKE_COLUMN,
                "export `{export}`: `{col}` partitions or clusters the table but its source \
                 column `{file}` has Cyrillic look-alike letters — rename it in the source, or, when it only clusters, set `cluster_by:` in the export's `load:` block to other columns or `none`"
            );
        }
    }
    Ok(())
}

/// `plan` rebuilt from `spec` — the columns and key ONE run recorded.
pub fn retype_plan(
    cfg: &crate::config::Config,
    plan: &LoadPlan,
    spec: &crate::state::LoadSpec,
    target: crate::types::target::ExportTarget,
) -> Result<LoadPlan> {
    let export = recorded_export(cfg, &plan.export_name)?;
    let load = load_block(cfg)?;
    let mappings = spec.columns.iter().map(|c| c.to_mapping()).collect();
    let report = crate::type_report::report_from_mappings(
        export,
        plan.unit.clone(),
        mappings,
        &crate::types::policy::TypePolicy::warn_only(),
        Some(target),
        &spec.finer_than_microsecond_columns(),
    );
    let mut keys = RecordedKeys::new();
    if let Some(pk) = &spec.primary_key {
        keys.insert((export.name.clone(), plan.unit.clone()), pk.clone());
    }
    build_plans_keyed(
        cfg,
        &load,
        vec![report],
        &keys,
        SpecFit::Strict,
        &plan.targets,
    )?
    .pop()
    .ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "one report yields one plan",
        )
    })
}

/// [`build_plans_keyed`] with no recorded keys.
#[cfg(any(test, feature = "testkit"))]
pub fn test_plan(
    mode: LoadMode,
    gcs_prefix: &str,
    targets: std::sync::Arc<dyn Targets>,
) -> LoadPlan {
    LoadPlan {
        deleted_flag: false,
        renames: Vec::new(),
        rename_warnings: Vec::new(),
        refusal: None,
        landings: Vec::new(),
        declares_types: true,
        export_name: "orders".into(),
        unit: None,
        table: "orders".into(),
        partition: None,
        specs: vec![],
        gcs_prefix: gcs_prefix.into(),
        destination: crate::config::DestinationConfig::default(),
        load: LoadSection {
            deleted_flag: None,
            layout: None,
            target: LoadTarget::Bigquery {
                project: "p".into(),
                dataset: "d".into(),
            },
            cleanup_source: false,
            pk: KeyColumns::Columns(vec!["id".into()]),
            allow_source_drift: false,
            gc_orphans: false,
            cluster_by: KeyColumns::None,
            partition: None,
        },
        mode,
        cursor_column: None,
        continued_key: false,
        pk: vec!["id".into()],
        clustering: Clustering::Auto(vec![]),
        pinned_run: None,
        layout: CdcLayout::LogAndView,
        source_key: String::new(),
        targets,
    }
}

#[cfg(any(test, feature = "testkit"))]
pub fn build_plans(
    cfg: &crate::config::Config,
    load: &LoadSection,
    reports: Vec<crate::type_report::ExportTypeReport>,
    targets: &std::sync::Arc<dyn Targets>,
) -> Result<Vec<LoadPlan>> {
    build_plans_keyed(
        cfg,
        load,
        reports,
        &RecordedKeys::new(),
        SpecFit::Strict,
        targets,
    )
}

/// Resolve `pk` and `cluster_by` for one export from its `load:` block, the key `rivet run` recorded, and the warehouse column types.
pub fn resolve_keys(
    export: &str,
    load: &LoadSection,
    recorded: Option<&[String]>,
    specs: &[TargetColumnSpec],
    fit: SpecFit,
    targets: &dyn Targets,
) -> Result<(Vec<String>, Vec<String>)> {
    let pk = match &load.pk {
        KeyColumns::Columns(cols) => cols.iter().map(|c| folded(c)).collect(),
        KeyColumns::Auto => recorded.map(<[String]>::to_vec).unwrap_or_default(),
        KeyColumns::None => Vec::new(),
    };
    let warehouse = targets.warehouse_of(&load.target);
    let max = warehouse.cluster_limit();
    let type_of = |c: &str| {
        specs
            .iter()
            .find(|s| s.column_name == c)
            .map(|s| &s.target_type)
    };
    if fit == SpecFit::Strict
        && let Some(missing) = pk.iter().find(|c| type_of(c).is_none())
    {
        let fix = match &load.pk {
            KeyColumns::Auto => {
                "`rivet run` recorded it as the source table's key; name the export's own key \
                 columns under `pk:` in its `load:` block"
            }
            KeyColumns::None | KeyColumns::Columns(_) => "fix `pk` in the export's `load:` block",
        };
        crate::rivet_bail!(
            crate::error::codes::LOAD_KEY_COLUMN_INVALID,
            "export `{export}`: primary-key column `{missing}` {NOT_A_COLUMN} — \
             the dedup view partitions by it. {fix}"
        );
    }
    let cluster_by = match &load.cluster_by {
        KeyColumns::None => Vec::new(),
        KeyColumns::Columns(cols) => {
            if let Some(max) = max
                && cols.len() > max
            {
                crate::rivet_bail!(
                    crate::error::codes::LOAD_KEY_COLUMN_INVALID,
                    "export `{export}`: `cluster_by` names {} columns; {} clusters on at most {max}",
                    cols.len(),
                    warehouse.label()
                );
            }
            for c in cols {
                match type_of(c) {
                    None if fit == SpecFit::Deferred => {}
                    None => crate::rivet_bail!(
                        crate::error::codes::LOAD_KEY_COLUMN_INVALID,
                        "export `{export}`: `cluster_by` column `{c}` {NOT_A_COLUMN}"
                    ),
                    Some(t) => {
                        if let Some(types) = warehouse.unclusterable(t) {
                            crate::rivet_bail!(
                                crate::error::codes::LOAD_KEY_COLUMN_INVALID,
                                "export `{export}`: {} cannot cluster on `{c}` ({t}); clusterable \
                                 types are {types}",
                                warehouse.label()
                            );
                        }
                    }
                }
            }
            cols.clone()
        }
        KeyColumns::Auto => {
            let mut cols = Vec::new();
            for c in &pk {
                match type_of(c) {
                    Some(t) if warehouse.unclusterable(t).is_some() => eprintln!(
                        "  warning: export `{export}`: not clustering on key column `{c}` — \
                         {} cannot cluster a {t} column",
                        warehouse.label()
                    ),
                    Some(_) => cols.push(c.clone()),
                    None => {}
                }
            }
            if let Some(max) = max
                && cols.len() > max
            {
                eprintln!(
                    "  note: export `{export}`: clustering on the first {max} of {} key columns",
                    cols.len()
                );
                cols.truncate(max);
            }
            cols
        }
    };
    Ok((pk, cluster_by))
}

/// Resolve `partition` for one export against the warehouse column types (ADR-0034 D3).
pub fn resolve_partition(
    export: &str,
    load: &LoadSection,
    mode: LoadMode,
    specs: &[TargetColumnSpec],
    fit: SpecFit,
    targets: &dyn Targets,
) -> Result<Option<TablePartition>> {
    let Some(spec) = &load.partition else {
        return Ok(None);
    };
    if fit == SpecFit::Deferred
        && let Some(col) = spec.form.column()
        && !specs.iter().any(|s| s.column_name == col)
    {
        return Ok(None);
    }
    let column_type = |c: &str| -> Result<TargetType> {
        if !crate::load::is_safe_load_ident(c) {
            crate::rivet_bail!(
                crate::error::codes::LOAD_IDENTIFIER_UNSAFE,
                "export `{export}`: partition column `{}` is not a plain SQL identifier \
                 ([A-Za-z_][A-Za-z0-9_]*)",
                c.escape_default()
            );
        }
        specs
            .iter()
            .find(|s| s.column_name == c)
            .map(|s| s.target_type.clone())
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::LOAD_KEY_COLUMN_INVALID,
                    format!("export `{export}`: partition column `{c}` {NOT_A_COLUMN}"),
                )
            })
    };
    let warehouse = targets.warehouse_of(&load.target);
    let (key, expr) = warehouse.partition_expr(export, spec, &column_type)?;
    if let Some(w) = moving_partition_warning(export, warehouse, mode, &key) {
        eprintln!("{w}");
    }
    if hourly_partitions_outlive_the_table(warehouse, &key, spec.expiration_days) {
        eprintln!("{}", hourly_limit_warning(export));
    }
    if mode != LoadMode::Full {
        if spec.require_filter {
            eprintln!(
                "  note: export `{export}`: `require_filter` shapes a full-load table; the change \
                 log `__changes` cannot require a partition filter, since the current-state view \
                 reads all of it"
            );
        }
        if key.is_load_date() && spec.expiration_days.is_some() {
            eprintln!(
                "  note: export `{export}`: load-date partitions of the change log `__changes` \
                 (the load time, or `_rivet_exported_at`) do not expire — expiring them would \
                 drop rows that never changed from the current-state view"
            );
        }
    }
    Ok(Some(TablePartition {
        key,
        expr,
        expiration_days: spec.expiration_days,
        require_filter: spec.require_filter,
    }))
}

/// Whether an hourly key with this expiry can outgrow BigQuery's per-table partition cap.
pub fn moving_partition_warning(
    export: &str,
    warehouse: &dyn target::Warehouse,
    mode: LoadMode,
    key: &PartitionKey,
) -> Option<String> {
    let col = key.column()?;
    (warehouse.dedups_within_a_partition_only()
        && mode == LoadMode::Cdc
        && !crate::types::ident::is_creation_stamp(col))
    .then(|| {
        format!(
            "  warning: export `{export}`: the change log is partitioned by `{col}`, which is not \
             a creation stamp — a row whose `{col}` changes leaves its older version in the old \
             partition for ever (merges never cross partitions). The view still reads only the \
             latest; partition by the date a row was created to keep one row per key"
        )
    })
}

/// The hourly-partition limit warning: the lossless fix first; expiry only as the deletion it is.
pub fn hourly_limit_warning(export: &str) -> String {
    format!(
        "  warning: export `{export}`: hourly partitions reach BigQuery's \
         {MAX_TABLE_PARTITIONS}-partition limit after {HOURLY_LIFETIME_DAYS} days — use \
         `granularity: day`. (`expiration_days` at most {HOURLY_LIFETIME_DAYS} also avoids it, \
         but BigQuery then DELETES every partition older than that — rivet never sets it for you.)"
    )
}

/// Whether a BigQuery table partitioned by `key` can outgrow its per-table partition cap.
pub fn hourly_partitions_outlive_the_table(
    warehouse: &dyn target::Warehouse,
    key: &PartitionKey,
    expiration_days: Option<u32>,
) -> bool {
    warehouse.caps_partitions_per_table()
        && matches!(
            key,
            PartitionKey::Time {
                granularity: Granularity::Hour,
                ..
            }
        )
        && expiration_days.is_none_or(|d| d > HOURLY_LIFETIME_DAYS)
}

/// A type's name without parameters for a message: `NUMERIC(12, 2)` → `NUMERIC`, `ARRAY<INT64>` → `ARRAY`.
pub fn base_type(target_type: &TargetType) -> String {
    target_type
        .to_string()
        .split(['(', '<'])
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_uppercase()
}

/// The names a load of `table` writes beside it: its change log and the warehouse's scratch tables.
fn made_beside(
    warehouse: &dyn crate::load::target::Warehouse,
    table: &str,
    mode: LoadMode,
) -> Vec<String> {
    let mut names = warehouse.scratch_tables(table, mode);
    if !matches!(mode, LoadMode::Full) {
        names.push(format!("{table}__changes"));
    }
    names
}

/// The refusal of load targets `a` and `b` that both write the warehouse object `object`.
fn target_collision(
    warehouse: &dyn crate::load::target::Warehouse,
    object: &str,
    (a, b): (&str, &str),
) -> anyhow::Error {
    let one_name = if a != b && warehouse.table_identity(a) == warehouse.table_identity(b) {
        format!(
            ": {} does not tell table names apart by letter case",
            warehouse.label()
        )
    } else {
        String::new()
    };
    crate::error::coded(
        crate::error::codes::LOAD_TARGET_COLLISION,
        format!(
            "two exports resolve to the same warehouse object `{object}` (load targets `{a}` \
             and `{b}`){one_name} — each would clobber the other (a full OVERWRITE vs a \
             cdc/incremental append share the object and its ledger). An export with `query:` \
             loads into a table named after its `name:`, so give it another one, and a \
             `prefix:` of its own; or load one of the two with a config of its own whose `load:` \
             block names another dataset, schema or database."
        ),
    )
}

/// Reject two exports that touch the SAME warehouse object.
pub fn reject_duplicate_target_tables(
    warehouse: &dyn crate::load::target::Warehouse,
    plans: &[(&str, LoadMode)],
) -> Result<()> {
    let mut seen: std::collections::HashMap<String, &str> = std::collections::HashMap::new();
    for (t, mode) in plans {
        let beside = made_beside(warehouse, t, *mode);
        for o in std::iter::once(t.to_string()).chain(beside) {
            if let Some(prior) = seen.insert(warehouse.table_identity(&o), t) {
                return Err(target_collision(warehouse, &o, (prior, t)));
            }
        }
    }
    Ok(())
}

/// Refuse a load whose table, spelled another way, or a name it writes beside it is what an export of `cfg` outside the selection loads into.
fn refuse_writing_over_an_unselected_target(
    cfg: &crate::config::Config,
    plans: &[LoadPlan],
) -> Result<()> {
    let declared = crate::config::declared_exports(cfg, None)?;
    let Some(first) = plans.first() else {
        return Ok(());
    };
    let warehouse = first.warehouse();
    let mut held: std::collections::HashMap<String, Vec<String>> = std::collections::HashMap::new();
    for export in &declared {
        let tables = match export.multiplex_tables() {
            Some(units) => units.iter().map(|u| folded_table(u)).collect(),
            None => vec![folded_table(&source_table_of(export, None))],
        };
        for table in tables {
            held.entry(warehouse.table_identity(&table))
                .or_default()
                .push(table);
        }
    }
    for plan in plans {
        let beside = made_beside(warehouse, &plan.table, plan.mode);
        for name in std::iter::once(plan.table.clone()).chain(beside) {
            let holders = held.get(&warehouse.table_identity(&name));
            if let Some(other) = holders.and_then(|h| h.iter().find(|t| **t != plan.table)) {
                return Err(target_collision(warehouse, &name, (&plan.table, other)));
            }
        }
    }
    Ok(())
}

/// The engine of the config's source, whose change log the load reads.
pub(crate) fn source_engine(config_path: &str) -> Result<crate::config::SourceType> {
    let yaml = std::fs::read_to_string(config_path)
        .or_code(&crate::error::codes::CONFIG_FILE_UNREADABLE)
        .with_context(|| format!("reading config {config_path}"))?;
    let cfg = crate::config::Config::from_yaml(&yaml).context("parsing rivet config")?;
    Ok(cfg.source.source_type)
}
