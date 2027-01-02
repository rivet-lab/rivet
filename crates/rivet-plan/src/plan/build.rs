//! Build a [`ResolvedRunPlan`](super::contract::ResolvedRunPlan) from config and CLI flags.

use crate::access::RunSessions;
use crate::config::capability::EngineCapabilities as _;
use crate::scalar::{count_usize, to_i64};
use crate::sql::{Statement, TableName, UNHELD_KEY};
use std::collections::BTreeMap;
use std::path::Path;

use crate::config::capability::Capability;
use crate::config::{Config, ExportConfig, ExportMode, SourceConfig};
use crate::error::Result;
use crate::sql::dialect::{SqlEngine, default_batch_rows};
use crate::tuning::{SourceTuning, StatementLimits};

use crate::plan::contract::{
    ChunkedPlan, ExtractionStrategy, IncrementalCursorPlan, KeysetPlan, PagedMode, ResolvedRunPlan,
};
use crate::plan::cursor_admission::admit_incremental_cursor;

use crate::source::{missing_relation_refusal, names_a_missing_relation};
pub use crate::types::parse_column_overrides as parse_column_overrides_pub;
use crate::types::parse_column_overrides;
pub(crate) use rivet_load::facade::load_settings::{continued_key, keyset_continued_key};

/// Build a [`ResolvedRunPlan`] from config and CLI flags.
pub(crate) fn partition_rollover_of(
    config: &Config,
    export: &ExportConfig,
) -> Option<crate::plan::rollover::PartitionRollover> {
    crate::plan::load_settings::resolved_partition(config, export, export.snapshot_label.as_deref())
        .and_then(rollover_of)
}

/// The budget a CDC table's change parts must keep.
pub fn cdc_partition_rollover(
    config: &Config,
    export: &ExportConfig,
    table: &str,
) -> Option<crate::plan::rollover::PartitionRollover> {
    let layout = crate::plan::load_settings::resolved_layout(config, export, Some(table));
    (!layout.log_is_disposable())
        .then(|| crate::plan::load_settings::resolved_partition(config, export, Some(table)))
        .flatten()
        .and_then(rollover_of)
}

/// A COLUMN partition as the writer's budget; other partition forms are not countable.
fn rollover_of(
    spec: crate::config::load::PartitionSpec,
) -> Option<crate::plan::rollover::PartitionRollover> {
    match spec.form {
        crate::config::load::PartitionForm::Column {
            column,
            granularity,
        } => Some(crate::plan::rollover::PartitionRollover {
            column,
            granularity,
            cap: count_usize(crate::plan::rollover::MAX_PARTITIONS_PER_JOB),
        }),
        crate::config::load::PartitionForm::Range { .. }
        | crate::config::load::PartitionForm::Ingestion(_) => None,
    }
}

/// The resolved plan of `export` for a plain run: no held probe, and no validate, reconcile or resume.
pub fn build_plan(
    sessions: &RunSessions,
    config: &Config,
    export: &ExportConfig,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
) -> Result<ResolvedRunPlan> {
    build_plan_on(
        None, sessions, config, export, config_dir, false, false, false, params,
    )
}

/// Refuse a setting of `export` that reads a column the account may not `SELECT`.
fn refuse_hidden_read_columns(
    table: &str,
    export: &ExportConfig,
    readable: &[String],
) -> Result<()> {
    let named = [
        ("cursor_column", &export.cursor_column),
        ("cursor_fallback_column", &export.cursor_fallback_column),
        ("chunk_column", &export.chunk_column),
        ("time_column", &export.time_column),
        ("partition_by", &export.partition_by),
    ];
    let key = export.chunk_by_key.iter().flat_map(|k| k.columns());
    let named = named
        .into_iter()
        .filter_map(|(setting, column)| column.as_deref().map(|c| (setting, c)))
        .chain(key.map(|c| ("chunk_by_key", c.as_str())));
    for (setting, column) in named {
        if seeded!(
            "column-grants-hidden-cursor-column-uncoded",
            false,
            !readable.iter().any(|c| c.eq_ignore_ascii_case(column))
        ) {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_COLUMNS_UNREADABLE,
                "`{table}`: `{setting}: {column}` names a column `{column}` this account may not SELECT \
                 under `columns_from: grants`, so the read would fail on the server; nothing was read \
                 or written. GRANT SELECT on `{column}`, or name a readable column in `{setting}`"
            );
        }
    }
    Ok(())
}

/// A connection to `source`, opened from its resolved URL.
pub fn connect_source(
    sessions: &RunSessions,
    source: &crate::config::SourceConfig,
) -> Result<Box<dyn crate::source::Source>> {
    sessions.open(source)
}

/// `export` reading only the columns the account may `SELECT`, or `None` when there is nothing to project.
pub fn project_table_read(
    probe: Option<&mut (dyn crate::source::Source + '_)>,
    sessions: &RunSessions,
    source: &crate::config::SourceConfig,
    export: &ExportConfig,
) -> Result<Option<ExportConfig>> {
    let Some(table) = export.table_name().filter(|_| {
        seeded!(
            "column-grants-batch-read-unprojected",
            false,
            source.columns_from_grants()
        ) && export.table_select.is_none()
    }) else {
        return Ok(None);
    };
    let readable = match probe {
        Some(src) => src.catalog().readable_columns(table)?,
        None => sessions.ask(source, |src| src.catalog().readable_columns(table))?,
    };
    if let Some(readable) = &readable {
        refuse_hidden_read_columns(table.as_written(), export, &readable.columns)?;
    }
    let select = readable.map(|r| r.select);
    let mut out = export.clone();
    out.table_select = select;
    Ok(Some(out))
}

/// The refusal of a batch plan for a `mode: cdc` export.
fn cdc_has_no_batch_plan(export: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::PLAN_NOTHING_TO_PLAN,
        format!(
            "export '{export}': cdc mode has no batch plan — CDC exports stream changes continuously and \
             are run with `rivet run` (or the `rivet cdc` subcommand), not `rivet plan` / `rivet \
             apply`. Plan the batch exports separately, or run this one with `rivet run`."
        ),
    )
}

/// The settings of a batch read, whose batch is the engine's own default where the config names none; a read of whole documents has no time limit then.
pub(super) fn batch_tuning(
    source: &SourceConfig,
    merged: Option<&crate::tuning::TuningConfig>,
) -> SourceTuning {
    let tuning = SourceTuning::from_config(merged);
    match SqlEngine::try_from(source.source_type) {
        Ok(engine) => tuning.with_default_rows(merged, default_batch_rows(engine)),
        Err(_) => tuning.without_a_default_limit(merged),
    }
}

/// The limits of every question asked of `source` for `export` outside the read of its rows.
pub fn question_limits(source: &SourceConfig, export: &ExportConfig) -> StatementLimits {
    batch_tuning(source, source.tuning_of(export).as_ref()).question_limits()
}

/// The refusal of a `mode` that needs a setting the export does not have.
fn mode_needs(export: &ExportConfig, mode: &str, setting: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::CONFIG_MODE_SETTING_INVALID,
        format!("export '{}': {mode} mode requires '{setting}'", export.name),
    )
}

/// The cursor an incremental export reads by.
fn incremental_cursor(export: &ExportConfig) -> Result<IncrementalCursorPlan> {
    let primary_column = export
        .cursor_column
        .clone()
        .ok_or_else(|| mode_needs(export, "incremental", "cursor_column"))?;
    let fallback_column = export.cursor_fallback_column.clone();
    let mode = export.incremental_cursor_mode;
    let settle = match &export.settle {
        Some(s) => Some(crate::plan::SettlePlan {
            column: s.column.clone(),
            after_secs: s.after_secs()?,
        }),
        None => None,
    };
    Ok(IncrementalCursorPlan {
        primary_column,
        fallback_column,
        mode,
        settle,
    })
}

/// The days a `time_window` export reads, and the column it reads them by.
fn time_window_strategy(export: &ExportConfig) -> Result<ExtractionStrategy> {
    let column = export
        .time_column
        .clone()
        .ok_or_else(|| mode_needs(export, "time_window", "time_column"))?;
    let days_window = export
        .days_window
        .ok_or_else(|| mode_needs(export, "time_window", "days_window"))?;
    Ok(ExtractionStrategy::TimeWindow {
        column,
        column_type: export.time_column_type,
        days_window,
    })
}

/// Refuse a batch plan of a change stream.
fn refuse_cdc_plan(export: &ExportConfig) -> Result<()> {
    if export.mode == ExportMode::Cdc {
        crate::rivet_bail!(
            crate::error::codes::PLAN_NOTHING_TO_PLAN,
            "export '{}': cdc mode has no batch plan — CDC exports stream changes continuously and \
             are run with `rivet run` (or the `rivet cdc` subcommand), not `rivet plan` / `rivet \
             apply`. Plan the batch exports separately, or run this one with `rivet run`.",
            export.name
        );
    }
    Ok(())
}

/// [`build_plan`], with the chunk planner's catalog probe asked on `probe` when the caller holds one.
#[allow(clippy::too_many_arguments)]
pub fn build_plan_on(
    mut probe: Option<&mut dyn crate::source::Source>,
    sessions: &RunSessions,
    config: &Config,
    export: &ExportConfig,
    config_dir: &Path,
    validate: bool,
    reconcile: bool,
    resume: bool,
    params: Option<&BTreeMap<String, String>>,
) -> Result<ResolvedRunPlan> {
    refuse_cdc_plan(export)?;
    let tuning = batch_tuning(&config.source, config.source.tuning_of(export).as_ref());
    if let Some(src) = probe.as_deref_mut() {
        src.limit_statements(tuning.question_limits())?;
    }
    let projected = project_table_read(probe.as_deref_mut(), sessions, &config.source, export)?;
    let export = projected.as_ref().unwrap_or(export);
    let (resolved, written) = export.resolve_query_and_template(config_dir, params)?;
    let bounded = |q: Statement| bound_query(config, export, q);
    let query_template = written
        .filter(|w| *w != resolved)
        .map(bounded)
        .transpose()?
        .map(Statement::into_text);
    let catalog_query =
        (export.split.is_some() || export.partition_window.is_some()).then(|| resolved.clone());
    let base_query = bounded(resolved)?;

    if let Some(src) = probe.as_deref_mut() {
        src.limit_statements(tuning.probe_limits())?;
    }

    let mut single_pass_of = None;
    let strategy = match export.mode {
        ExportMode::Full => full_strategy(config, export),
        ExportMode::Incremental => {
            let cursor = incremental_cursor(export)?;
            let column = &cursor.primary_column;
            admit_incremental_cursor(probe, sessions, config, export, &base_query, column)?;
            ExtractionStrategy::Incremental(cursor)
        }
        ExportMode::Chunked => {
            let (strategy, stands_for) =
                resolve_chunked_strategy(probe, sessions, config, export, &tuning)?;
            single_pass_of = stands_for;
            strategy
        }
        ExportMode::TimeWindow => time_window_strategy(export)?,
        ExportMode::Cdc => return Err(cdc_has_no_batch_plan(&export.name)),
    };

    let (compression, compression_level) = export.effective_compression();
    let (destination, destination_written) = crate::destination::placeholder::resolve_destination(
        export.destination.clone(),
        &crate::destination::placeholder::PlaceholderContext::for_today(export.family()),
    );
    Ok(ResolvedRunPlan {
        export_name: export.name.clone(),
        bytes_read: Default::default(),
        parts_landed: Default::default(),
        nulled_cells: Default::default(),
        window_day: Default::default(),
        single_pass_of,
        collection_incarnation: None,
        found_tables: Vec::new(),
        partition_rollover: partition_rollover_of(config, export),
        source_table: export
            .snapshot_label
            .clone()
            .or_else(|| export.table.clone()),
        base_query,
        query_template,
        catalog_query,
        destination_written,
        is_split_unit: export.split.is_some(),
        split_window: export.split.as_ref().map(|s| crate::manifest::SplitWindow {
            key_column: s.key_column.clone(),
            lo: s.lo.clone(),
            hi: s.hi.clone(),
        }),
        strategy,
        format: export.format,
        compression,
        compression_level,
        max_file_size_bytes: export.max_file_size_bytes(),
        upload_parallelism: export.upload_parallelism,
        skip_empty: export.skip_empty,
        meta_columns: export.meta_columns.clone(),
        destination,
        quality: export.quality.clone(),
        tuning,
        validate: validate || reconcile,
        reconcile,
        resume,
        verify: export.verify,
        source: config.source.clone(),
        column_overrides: crate::types::overrides_for_unit(
            &parse_column_overrides(&export.columns, &export.name)?,
            export.table.as_deref(),
        ),
        schema_drift_policy: export.on_schema_drift,
        shape_drift_warn_factor: export.shape_drift_warn_factor.unwrap_or(2.0),
        parquet: export.parquet.clone(),
    })
}

/// `export` with the planner's resolutions written in, so a description of it describes what `run` executes.
pub fn export_as_planned(export: &ExportConfig, strategy: &ExtractionStrategy) -> ExportConfig {
    let mut planned = export.clone();
    if export.mode != ExportMode::Chunked {
        return planned;
    }
    match strategy {
        ExtractionStrategy::Chunked(range) => {
            planned.chunk_column = Some(range.column.clone());
            planned.chunk_size = range.chunk_size;
        }
        ExtractionStrategy::Keyset(keyset) => {
            planned.chunk_column = None;
            planned.chunk_by_key =
                crate::config::ChunkKey::new(keyset.columns().map(str::to_string).collect());
            planned.chunk_size = keyset.chunk_size;
        }
        ExtractionStrategy::Snapshot => {
            planned.mode = ExportMode::Full;
            planned.chunk_column = None;
        }
        ExtractionStrategy::Incremental(_) | ExtractionStrategy::TimeWindow { .. } => {}
    }
    planned
}

/// The strategy for `mode: full`.
fn full_strategy(config: &Config, export: &ExportConfig) -> ExtractionStrategy {
    let source_type = config.source.source_type;
    if let Some(mongo) = source_type.honoured_mongo_options(config.source.mongo.as_ref())
        && let Some(page) = mongo.page_size
    {
        return ExtractionStrategy::Keyset(KeysetPlan {
            key_column: "_id".to_string(),
            chunk_size: page,
            checkpoint: mongo.resume,
            incremental: continued_key(config, export).is_some(),
            parallel: export.parallel,
            key_rest: Vec::new(),
        });
    }
    if source_type
        .refusal(Capability::Mode(ExportMode::Chunked))
        .is_some()
        && crate::config::parallel_fans_out(export.parallel)
    {
        log::warn!(target: "rivet::plan::build",
            "export '{}': parallel: {} has no effect on a Mongo full export without \
             `source.mongo.page_size` — parallelism fans out the `_id`-range reader, which pages \
             by `_id`. Set `source.mongo.page_size` to enable it, or remove `parallel`.",
            export.name,
            export.parallel
        );
    }
    ExtractionStrategy::Snapshot
}

/// `q` narrowed to the export's key range and partition window; a source with no SQL dialect refuses either.
fn bound_query(config: &Config, export: &ExportConfig, q: Statement) -> Result<Statement> {
    let engine = SqlEngine::try_from(config.source.source_type);
    let q = match &export.split {
        Some(s) => {
            crate::sql::key_window_sql(engine?, q, &s.key_column, s.lo.as_deref(), s.hi.as_deref())
        }
        None => q,
    };
    Ok(match &export.partition_window {
        Some(w) => crate::plan::partition::apply_bucket(&q, w, engine?),
        None => q,
    })
}

/// Resolve the strategy for `mode: chunked`.
pub fn chunked_without_table_error(export: &ExportConfig) -> Option<String> {
    if export.table.is_some() {
        return None;
    }
    if export.chunk_column.is_some() && export.chunk_size_memory_mb.is_none() {
        return None;
    }
    if export.chunk_by_key.is_some() {
        return Some(format!(
            "export '{}': `chunk_by_key:` needs the `table:` shortcut so the planner can \
             verify the key is backed by a unique index (an unindexed ORDER BY key would \
             filesort the whole table). Set `table:` instead of `query:`.",
            export.name
        ));
    }
    if export.chunk_size_memory_mb.is_some() {
        return Some(format!(
            "export '{}': `chunk_size_memory_mb:` only applies with the `table:` shortcut — \
             set `table:` (preferred) or remove `chunk_size_memory_mb:` and keep an explicit `chunk_size:`",
            export.name
        ));
    }
    Some(format!(
        "export '{}': chunked mode requires 'chunk_column' \
         (auto-resolve from PK is only supported with the `table:` shortcut)",
        export.name
    ))
}

/// The chunk planner's catalog probe, with the keyset keys narrowed to the types the cursor advances and the primary key and column types a composite `chunk_by_key` is checked against.
fn introspect_table(
    src: &mut dyn crate::source::Source,
    source_type: crate::config::SourceType,
    table: TableName<'_>,
    export: &ExportConfig,
) -> Result<crate::source::TableIntrospection> {
    let engine = SqlEngine::try_from(source_type)?;
    let tbl = table.as_written();
    let mut introspection = src
        .introspect_for_chunking(table)
        .map_err(|e| absent_or(src, engine, e, export, tbl))?;
    confirm_relation_exists(src, engine, tbl, &introspection)
        .map_err(|e| missing_relation_refusal(e, &export.name, Some(tbl), None))?;
    confirm_one_chunk_estimate(src, engine, tbl, export, &mut introspection)?;
    let composite = export
        .chunk_by_key
        .as_ref()
        .is_some_and(crate::config::ChunkKey::is_composite);
    let pages_by_key = export.chunk_by_key.is_some()
        || (export.chunk_column.is_none()
            && introspection.single_int_pk.is_none()
            && source_type.keyset_rules().pages_unique_key_without_int_pk);
    if !composite && pages_by_key && !introspection.keyset_keys.is_empty() {
        let overrides = parse_column_overrides(&export.columns, &export.name)?;
        let base = key_base_query(export, table);
        let mappings = src.catalog().type_mappings(&base, &overrides)?;
        let keys: Vec<&str> = introspection
            .keyset_keys
            .iter()
            .map(String::as_str)
            .collect();
        let stored = crate::source::stored_mappings(src, &base, &overrides, &keys)?;
        introspection.admit_keyset_keys(source_type, &mappings, &stored);
    }
    if composite {
        let overrides = parse_column_overrides(&export.columns, &export.name)?;
        introspection.read_composite_key(
            source_type,
            src,
            table,
            &key_base_query(export, table),
            &overrides,
        )?;
    }
    Ok(introspection)
}

/// `err` coded SOURCE_TABLE_NOT_FOUND when it names a missing relation and a one-row read of `tbl` does too; when the read says otherwise, the probe's miss as PLAN_SOURCE_UNREADABLE without the missing-relation error; any other error unchanged.
fn absent_or(
    src: &mut dyn crate::source::Source,
    source_type: SqlEngine,
    err: anyhow::Error,
    export: &ExportConfig,
    tbl: &str,
) -> anyhow::Error {
    if !names_a_missing_relation(&err) {
        return err;
    }
    let read = src.query_scalar(&crate::sql::bounded_count_sql(source_type, tbl, 1));
    if let Err(read) = &read
        && names_a_missing_relation(read)
    {
        return missing_relation_refusal(err, &export.name, Some(tbl), None);
    }
    let answered = read.map_or_else(|e| format!("fails: {e:#}"), |_| "succeeds".to_string());
    crate::error::coded(
        crate::error::codes::PLAN_SOURCE_UNREADABLE,
        format!(
            "export '{}': the chunk planner's catalog probe does not find `{tbl}`, but a read of \
             it {answered}. Qualify the table as `schema.table` so the probe can reach it",
            export.name
        ),
    )
}

/// Whether a failed introspection still lets an explicit `chunk_column:` plan on the column it names.
fn plans_on_the_column(export: &ExportConfig, err: &anyhow::Error) -> bool {
    export.chunk_column.is_some()
        && export.chunk_size_memory_mb.is_none()
        && export.chunk_by_key.is_none()
        && crate::error::code_of(err) != Some(crate::error::codes::SOURCE_TABLE_NOT_FOUND)
}

/// A failed introspection as the plan's refusal: a missing relation or a failed connect as it is, any other failure coded with the probe's remedy.
fn unreadable_introspection(err: anyhow::Error, export: &ExportConfig) -> anyhow::Error {
    let code = crate::error::code_of(&err);
    if code == Some(crate::error::codes::SOURCE_TABLE_NOT_FOUND)
        || err.is::<crate::error::StatementDurationTimeout>()
        || crate::error::connect_failure(&err).is_some()
    {
        return err;
    }
    let verdict = crate::error::CodedError::new(
        code.unwrap_or(crate::error::codes::PLAN_SOURCE_UNREADABLE),
        format!(
            "export '{}': chunked-mode introspection probe failed; set `chunk_column:` \
             (and `chunk_size:`) explicitly or check connectivity",
            export.name
        ),
    )
    .over(crate::error::retry::classify_error(&err));
    err.context(verdict)
}

/// Fail with the engine's missing-relation error when the catalog probe found nothing and `tbl` is absent; any other answer of the one-row read keeps the plan's own verdict.
fn confirm_relation_exists(
    src: &mut dyn crate::source::Source,
    source_type: SqlEngine,
    tbl: &str,
    introspection: &crate::source::TableIntrospection,
) -> Result<()> {
    if introspection.single_int_pk.is_some()
        || !introspection.keyset_keys.is_empty()
        || !introspection.int_columns.is_empty()
    {
        return Ok(());
    }
    match src.query_scalar(&crate::sql::bounded_count_sql(source_type, tbl, 1)) {
        Err(e) if names_a_missing_relation(&e) => Err(e),
        _ => Ok(()),
    }
}

/// The shape knobs that pin `mode: chunked` to range windows whatever the table's size.
fn explicit_chunk_shape(export: &ExportConfig) -> bool {
    export.chunk_count.is_some() || export.chunk_by_days.is_some() || export.chunk_checkpoint
}

/// The most rows one chunk of `export` can hold: its `chunk_size`, or the ceiling of the memory-sized range.
fn chunk_rows_ceiling(export: &ExportConfig) -> usize {
    if export.chunk_size_memory_mb.is_some() {
        MEMORY_CHUNK_MAX_ROWS
    } else {
        export.chunk_size
    }
}

/// Raises a catalog estimate that says the table fits one chunk to what a read bounded by that chunk finds, so a stale low estimate never downgrades `mode: chunked` to one pass.
fn confirm_one_chunk_estimate(
    src: &mut dyn crate::source::Source,
    source_type: SqlEngine,
    tbl: &str,
    export: &ExportConfig,
    introspection: &mut crate::source::TableIntrospection,
) -> Result<()> {
    let ceiling = chunk_rows_ceiling(export);
    let estimate = introspection.row_estimate;
    if export.chunk_by_key.is_some()
        || explicit_chunk_shape(export)
        || estimate <= 0
        || count_usize(estimate) > ceiling
        || seeded!("chunked-stale-estimate-trusted", true, false)
    {
        return Ok(());
    }
    let sql = crate::sql::bounded_count_sql(source_type, tbl, ceiling + 1);
    let read = src
        .query_scalar(&sql)?
        .and_then(|n| n.trim().parse::<i64>().ok())
        .unwrap_or(0);
    introspection.row_estimate = estimate.max(read);
    Ok(())
}

/// The query whose delivered columns a keyset key is checked against.
fn key_base_query(export: &ExportConfig, table: TableName<'_>) -> Statement {
    export
        .table_select
        .clone()
        .unwrap_or_else(|| table.select_all())
}

/// Refuse chunk settings that exclude each other.
fn check_chunk_knobs(export: &ExportConfig) -> Result<()> {
    if let Some(count) = export.chunk_count {
        crate::config::quantity::Knob::CHUNK_COUNT.validate_export(&export.name, count)?;
        if export.chunk_by_days.is_some() {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
                "export '{}': chunk_count and chunk_by_days are mutually exclusive",
                export.name
            );
        }
    }

    if let Some(key) = &export.chunk_by_key {
        let composite = key.is_composite();
        for (conflict, name) in [
            (export.chunk_column.is_some(), "chunk_column"),
            (export.chunk_by_days.is_some(), "chunk_by_days"),
            (export.chunk_count.is_some(), "chunk_count"),
            (
                composite && export.keyset_incremental,
                "keyset_incremental on a composite key",
            ),
        ] {
            if conflict {
                crate::rivet_bail!(
                    crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
                    "export '{}': chunk_by_key and {} are mutually exclusive",
                    export.name,
                    name
                );
            }
        }
    }
    Ok(())
}

/// The URL chunked mode asks the catalog on; an engine without the mode is refused first.
fn chunk_source_url(config: &Config, export: &ExportConfig) -> Result<crate::secret::Secret> {
    if let Some(r) = config
        .source
        .source_type
        .refusal(Capability::Mode(ExportMode::Chunked))
    {
        return Err(r.raise_in_export(&export.name));
    }
    config.source.resolve_url().map_err(|e| {
        crate::error::recoded(
            &e,
            crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
            format!(
                "export '{}': chunked mode needs the source URL for the introspection probe: {e}",
                export.name
            ),
        )
    })
}

/// The strategy of a chunked export, and the mode a single pass stands for.
fn resolve_chunked_strategy(
    probe: Option<&mut dyn crate::source::Source>,
    sessions: &RunSessions,
    config: &Config,
    export: &ExportConfig,
    tuning: &SourceTuning,
) -> Result<(ExtractionStrategy, Option<PagedMode>)> {
    check_chunk_knobs(export)?;
    let max_attempts = attempts_of(export, tuning.max_retries)?;

    let range_sliced = export.chunk_by_days.is_none();
    let can_probe_type = range_sliced && export.table.is_some();
    if let Some(column) = &export.chunk_column
        && export.chunk_size_memory_mb.is_none()
        && !can_probe_type
    {
        if range_sliced && export.table.is_none() {
            log::warn!(target: "rivet::plan::build",
                "export '{}': chunk_column '{}' is range-sliced by integer BETWEEN, but with \
                 `query:` (no `table:`) the planner cannot verify it is integer-family — a \
                 numeric/decimal/float key silently drops rows between windows. Use `table:` (so \
                 the type is checked), `chunk_by_key:` (keyset — any orderable indexed key), or \
                 ensure the column is integer.",
                export.name,
                export.chunk_column.as_deref().unwrap_or("")
            );
        }
        return Ok((
            chunked_plan(export, column.clone(), export.chunk_size, max_attempts),
            None,
        ));
    }

    let Some(table) = export.table_name() else {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_MODE_SETTING_INVALID,
            "{}",
            chunked_without_table_error(export).unwrap_or_else(|| {
                format!("export '{}': chunked mode needs `table:`", export.name)
            })
        );
    };
    let tbl = table.as_written();

    chunk_source_url(config, export)?;
    let introspection_result = match probe {
        Some(src) => introspect_table(src, config.source.source_type, table, export),
        None => sessions.ask(&config.source, |src| {
            introspect_table(src, config.source.source_type, table, export)
        }),
    };
    let introspection = match introspection_result {
        Ok(i) => i,
        Err(e)
            if let Some(column) = &export.chunk_column
                && plans_on_the_column(export, &e) =>
        {
            log::warn!(target: "rivet::plan::build",
                "export '{}': chunked-mode introspection probe failed ({e}) — cannot verify \
                 chunk_column '{}' is integer-family. Proceeding on the explicit column; if it is \
                 numeric/decimal/float, range chunking silently drops rows between integer windows. \
                 Qualify the table as `schema.table` so the probe can reach it, or use `chunk_by_key:`.",
                export.name,
                export.chunk_column.as_deref().unwrap_or("")
            );
            return Ok((
                chunked_plan(export, column.clone(), export.chunk_size, max_attempts),
                None,
            ));
        }
        Err(e) => return Err(unreadable_introspection(e, export)),
    };

    chunked_strategy_from_introspection(
        config.source.source_type,
        export,
        tbl,
        max_attempts,
        &introspection,
    )
}

/// How many times one chunk is tried: `chunk_max_attempts`, or the first try and `max_retries` more.
fn attempts_of(export: &ExportConfig, max_retries: u32) -> Result<u32> {
    export
        .chunk_max_attempts
        .or(max_retries.checked_add(1))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
                format!(
                    "export '{}': tuning.max_retries {max_retries} leaves no number for the first \
                     attempt. Set a value up to {}.",
                    export.name,
                    u32::MAX - 1
                ),
            )
        })
}

/// Decision half of [`resolve_chunked_strategy`], split at the introspection seam so strategy selection is unit-testable with a synthetic [`crate::source::TableIntrospection`].
fn heavy_chunk_warning(
    name: &str,
    chunk_size: usize,
    avg_row_bytes: Option<i64>,
    memory_mb_set: bool,
) -> Option<String> {
    const HEAVY_CHUNK_BYTES: i128 = 512 * 1024 * 1024;
    if memory_mb_set {
        return None;
    }
    let row_bytes = avg_row_bytes.filter(|b| *b > 0)?;
    let bytes_per_chunk = crate::config::quantity::Knob::wide(chunk_size) * i128::from(row_bytes);
    if bytes_per_chunk < HEAVY_CHUNK_BYTES {
        return None;
    }
    Some(format!(
        "export '{name}': chunk_size {chunk_size} × ~{row_bytes} B/row ≈ {} MB per chunk on a wide \
         table — a chunk this large can exceed the statement timeout (e.g. MySQL ERROR 3024) or \
         spike memory. Prefer `chunk_size_memory_mb:` (width-aware — each chunk stays bounded by \
         BYTES, not row count), or lower `chunk_size`.",
        bytes_per_chunk / (1024 * 1024),
    ))
}

/// Resolve a keyset plan's `(checkpoint, incremental)` recovery flags.
fn keyset_recovery(export: &ExportConfig) -> (bool, bool) {
    let incremental = keyset_continued_key(export).is_some();
    (export.chunk_checkpoint || incremental, incremental)
}

/// Refuse a MySQL keyset key under a `uuid` override.
fn refuse_mysql_uuid_keyset_key(
    source_type: crate::config::SourceType,
    export: &ExportConfig,
    key: &str,
) -> Result<()> {
    let uuid_override = export.columns.iter().any(|(c, t)| {
        c.eq_ignore_ascii_case(key)
            && matches!(
                crate::types::parse_type_str(t),
                Ok(crate::types::RivetType::Uuid)
            )
    });
    if let Some(cause) = source_type.keyset_rules().uuid_override_refusal
        && uuid_override
    {
        crate::config_bail!(
            crate::error::codes::CONFIG_KEYSET_KEY_UUID_OVERRIDE,
            "export '{}': keyset key '{}' carries a `uuid` override in `columns:` — {cause}. Key \
             the keyset on another unique column, or use `mode: full` for this table.",
            export.name,
            key
        );
    }
    Ok(())
}

/// What a `mode: chunked` export with no `chunk_by_key` pages by.
enum ImplicitKey<'a> {
    /// The configured `chunk_column`.
    Column(&'a str),
    /// The table's single-integer primary key.
    IntPk(&'a str),
    /// A single-column unique key, seek-paged: MySQL only (ADR-0020).
    UniqueKey(&'a str),
}

impl ImplicitKey<'_> {
    /// The mode that pages by this key.
    fn mode(&self) -> PagedMode {
        match self {
            ImplicitKey::Column(_) | ImplicitKey::IntPk(_) => PagedMode::Chunked,
            ImplicitKey::UniqueKey(_) => PagedMode::Keyset,
        }
    }
}

/// The key `export` pages by when it sets no `chunk_by_key`, or `None` when the table offers no safe one.
fn implicit_key<'a>(
    source_type: crate::config::SourceType,
    export: &'a ExportConfig,
    introspection: &'a crate::source::TableIntrospection,
) -> Option<ImplicitKey<'a>> {
    if let Some(column) = export.chunk_column.as_deref() {
        return Some(ImplicitKey::Column(column));
    }
    if let Some(pk) = introspection.single_int_pk.as_deref() {
        return Some(ImplicitKey::IntPk(pk));
    }
    source_type
        .keyset_rules()
        .pages_unique_key_without_int_pk
        .then(|| introspection.auto_keyset_key())
        .flatten()
        .map(ImplicitKey::UniqueKey)
}

/// The refusal of a range-sliced `chunk_column` that is not integer-family.
pub fn chunk_column_not_integer(export: &str, column: &str, where_found: &str) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::CONFIG_CHUNK_COLUMN_NOT_INTEGER,
        format!(
            "export '{export}': chunk_column '{column}' {where_found} is not an integer-family column — \
             range chunking derives integer min/max boundaries and slices with `BETWEEN`, so a \
             numeric/decimal/float/text key silently drops every value between two window \
             boundaries. Use `chunk_by_key: {column}` (keyset — any orderable indexed key), an \
             integer column, or `mode: full`."
        ),
    ))
}

/// [`implicit_key`], or the refusal of a shape chunked mode cannot page.
fn validated_implicit_key<'a>(
    source_type: crate::config::SourceType,
    export: &'a ExportConfig,
    tbl: &str,
    introspection: &'a crate::source::TableIntrospection,
) -> Result<ImplicitKey<'a>> {
    match implicit_key(source_type, export, introspection) {
        Some(ImplicitKey::Column(c)) => {
            let range_sliced = export.chunk_by_days.is_none();
            if range_sliced && !introspection.is_integer_column(c) {
                return Err(chunk_column_not_integer(
                    &export.name,
                    c,
                    &format!("on {tbl}"),
                ));
            }
            Ok(ImplicitKey::Column(c))
        }
        Some(ImplicitKey::UniqueKey(key)) => {
            refuse_mysql_uuid_keyset_key(source_type, export, key)?;
            Ok(ImplicitKey::UniqueKey(key))
        }
        Some(key) => Ok(key),
        None => {
            for (key, _) in &introspection.refused_keyset_keys {
                refuse_mysql_uuid_keyset_key(source_type, export, key)?;
            }
            let refused: String = introspection
                .refused_keyset_keys
                .iter()
                .map(|(col, cause)| format!(" Unique key '{col}' {cause}."))
                .collect();
            crate::rivet_bail!(
                crate::error::codes::PLAN_CHUNK_KEY_UNUSABLE,
                "export '{}': chunked mode found no safe shape on {} — no single-integer PK \
                 to range-chunk and no single-column UNIQUE/PRIMARY key to keyset-page.{refused} \
                 Set `chunk_column:` (integer) or `chunk_by_key:` (unique key) explicitly, \
                 add a unique index, or use `mode: full` to accept one long snapshot query.",
                export.name,
                tbl
            )
        }
    }
}

/// The rows per chunk `chunk_size_memory_mb` is clamped to, at the least.
const MEMORY_CHUNK_MIN_ROWS: usize = 10_000;
/// The rows per chunk `chunk_size_memory_mb` is clamped to, at the most.
const MEMORY_CHUNK_MAX_ROWS: usize = 5_000_000;

/// The rows one chunk holds: `chunk_size`, or what `chunk_size_memory_mb` comes to at the table's average row.
fn rows_per_chunk(
    export: &ExportConfig,
    tbl: &str,
    introspection: &crate::source::TableIntrospection,
) -> usize {
    let Some(mb) = export.chunk_size_memory_mb else {
        return export.chunk_size;
    };
    let row_bytes = introspection.avg_row_bytes.filter(|b| *b > 0).unwrap_or_else(|| {
        log::warn!(target: "rivet::plan::build",
            "export '{}': chunk_size_memory_mb set but {} has no pg_class stats yet (run ANALYZE?) — \
             defaulting to 512 B/row for sizing",
            export.name,
            tbl
        );
        512
    });
    let computed = to_i64(i128::from(mb) * 1024 * 1024 / i128::from(row_bytes)).max(1);
    let clamped = count_usize(computed).clamp(MEMORY_CHUNK_MIN_ROWS, MEMORY_CHUNK_MAX_ROWS);
    log::info!(target: "rivet::plan::build",
        "export '{}': chunk_size_memory_mb={} MB ÷ {} B/row ≈ {} rows (clamped to {})",
        export.name,
        mb,
        row_bytes,
        computed,
        clamped
    );
    clamped
}

/// Refuse a `chunk_by_key` the table has no such key for.
fn check_chunk_by_key(
    source_type: crate::config::SourceType,
    export: &ExportConfig,
    tbl: &str,
    chunk_key: &crate::config::ChunkKey,
    introspection: &crate::source::TableIntrospection,
) -> Result<()> {
    let key = chunk_key.lead();
    if chunk_key.is_composite() {
        if !introspection.is_usable_composite_key(chunk_key.columns()) {
            crate::rivet_bail!(
                crate::error::codes::PLAN_CHUNK_KEY_UNUSABLE,
                "export '{}': chunk_by_key {} is not a usable composite keyset key on {} — a \
                 list must be the table's PRIMARY KEY columns in key order (the primary key is \
                 [{}]), each of an integer / string / date / timestamp without time zone / uuid \
                 type. {UNHELD_KEY}. Name the primary key's columns in order, key on a single unique column, \
                 or use `mode: full`.",
                export.name,
                chunk_key,
                tbl,
                introspection.primary_key.join(", ")
            );
        }
    } else if !introspection.is_usable_keyset_key(key) {
        let cause = introspection
            .refused_keyset_key(key)
            .map(|c| format!(" Column '{key}' {c}."))
            .unwrap_or_else(|| format!(" {UNHELD_KEY}."));
        crate::rivet_bail!(
            crate::error::codes::PLAN_CHUNK_KEY_UNUSABLE,
            "export '{}': chunk_by_key '{}' is not a usable keyset key on {} — it must be a \
             single-column, NOT NULL, UNIQUE or PRIMARY key WHOSE TYPE the keyset cursor can \
             read ({}).{cause} Without a usable key, `ORDER BY {} LIMIT n` would also \
             full-scan + filesort. {}",
            export.name,
            key,
            tbl,
            source_type.keyset_rules().types,
            key,
            source_type.keyset_rules().remedy
        );
    }
    Ok(())
}

/// Keyset pages of `chunk_size` rows on `key`, then on `key_rest`.
fn keyset_plan(
    export: &ExportConfig,
    key: &str,
    key_rest: Vec<String>,
    chunk_size: usize,
) -> ExtractionStrategy {
    let (checkpoint, incremental) = keyset_recovery(export);
    ExtractionStrategy::Keyset(KeysetPlan {
        key_column: key.to_string(),
        chunk_size,
        checkpoint,
        incremental,
        parallel: export.parallel,
        key_rest,
    })
}

/// The strategy of a chunked export, from what the catalog says of its table.
fn chunked_strategy_from_introspection(
    source_type: crate::config::SourceType,
    export: &ExportConfig,
    tbl: &str,
    max_attempts: u32,
    introspection: &crate::source::TableIntrospection,
) -> Result<(ExtractionStrategy, Option<PagedMode>)> {
    let chunk_size = rows_per_chunk(export, tbl, introspection);

    if let Some(w) = heavy_chunk_warning(
        &export.name,
        chunk_size,
        introspection.avg_row_bytes,
        export.chunk_size_memory_mb.is_some(),
    ) {
        log::warn!(target: "rivet::plan::build", "{w}");
    }

    if let Some(chunk_key) = export.chunk_by_key.as_ref() {
        for column in chunk_key.columns() {
            refuse_mysql_uuid_keyset_key(source_type, export, column)?;
        }
        check_chunk_by_key(source_type, export, tbl, chunk_key, introspection)?;
        log::info!(target: "rivet::plan::build",
            "export '{}': keyset (seek) pagination on '{}' (chunk_size={})",
            export.name,
            chunk_key,
            chunk_size
        );
        let rest = chunk_key.rest().to_vec();
        return Ok((
            keyset_plan(export, chunk_key.lead(), rest, chunk_size),
            None,
        ));
    }

    let fits_one_chunk = !explicit_chunk_shape(export)
        && introspection.row_estimate > 0
        && count_usize(introspection.row_estimate) <= chunk_size;
    if seeded!("chunked-shape-validated-only-past-one-chunk", true, false) && fits_one_chunk {
        let stands_for = implicit_key(source_type, export, introspection).map(|k| k.mode());
        return Ok((ExtractionStrategy::Snapshot, stands_for));
    }
    let key = validated_implicit_key(source_type, export, tbl, introspection)?;

    if fits_one_chunk {
        log::info!(target: "rivet::plan::build",
            "export '{}': {} has ~{} rows ≤ chunk_size {}; downgrading chunked → snapshot",
            export.name,
            tbl,
            introspection.row_estimate,
            chunk_size,
        );
        return Ok((ExtractionStrategy::Snapshot, Some(key.mode())));
    }

    let column = match key {
        ImplicitKey::Column(c) => c.to_string(),
        ImplicitKey::IntPk(col) => {
            log::warn!(target: "rivet::plan::build",
                "export '{}': chunk_column not set — auto-resolved to '{}' \
                 from the single-integer primary key on {}. \
                 Set `chunk_column:` explicitly to pin the choice and silence this warning.",
                export.name,
                col,
                tbl
            );
            col.to_string()
        }
        ImplicitKey::UniqueKey(key) => {
            log::warn!(target: "rivet::plan::build",
                "export '{}': {} has no single-integer PK — auto-selected keyset \
                 (seek) pagination on unique key '{}'. Set `chunk_by_key:` explicitly \
                 to pin the choice and silence this warning.",
                export.name,
                tbl,
                key
            );
            return Ok((keyset_plan(export, key, Vec::new(), chunk_size), None));
        }
    };

    Ok((chunked_plan(export, column, chunk_size, max_attempts), None))
}

/// A range-chunked strategy on `column` carrying the export's own chunk knobs.
fn chunked_plan(
    export: &ExportConfig,
    column: String,
    chunk_size: usize,
    max_attempts: u32,
) -> ExtractionStrategy {
    ExtractionStrategy::Chunked(ChunkedPlan {
        column,
        chunk_size,
        chunk_count: export.chunk_count,
        parallel: export.parallel,
        by_days: export.chunk_by_days,
        checkpoint: export.chunk_checkpoint,
        max_attempts,
    })
}

/// Substitute placeholders in `destination.path` and `destination.prefix`.
pub fn expand_destination_templates(
    dest: crate::config::DestinationConfig,
    export_name: &str,
) -> crate::config::DestinationConfig {
    let ctx = crate::destination::placeholder::PlaceholderContext::for_today(export_name);
    crate::destination::placeholder::expand_destination(dest, &ctx)
}

#[cfg(test)]
mod tests {
    use crate::access::no_sessions;
    use crate::config::SourceType;
    use crate::config::capability::EngineCapabilities as _;
    use crate::config::{
        CompressionType, Config, DestinationConfig, DestinationType, ExportConfig, ExportMode,
        IncrementalCursorMode, SourceConfig, TimeColumnType,
    };
    use crate::error::Result;
    use crate::plan::build::{
        absent_or, attempts_of, build_plan, build_plan_on, cdc_partition_rollover, chunked_plan,
        chunked_strategy_from_introspection, chunked_without_table_error, confirm_relation_exists,
        expand_destination_templates, export_as_planned, full_strategy, heavy_chunk_warning,
        introspect_table, partition_rollover_of, plans_on_the_column, project_table_read,
        resolve_chunked_strategy, unreadable_introspection,
    };
    use crate::plan::contract::{ExtractionStrategy, KeysetPlan, PagedMode, ResolvedRunPlan};
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::sql::dialect::SqlEngine;
    use crate::tuning::SourceTuning;
    use std::collections::BTreeMap;
    use std::path::Path;

    /// A chunk is tried once and `max_retries` times more; a count with no room for the first try is refused.
    #[test]
    fn a_chunk_is_tried_once_more_than_it_is_retried() {
        let mut export = minimal_export();
        assert_eq!(attempts_of(&export, 0).unwrap(), 1);
        assert_eq!(attempts_of(&export, u32::MAX - 1).unwrap(), u32::MAX);
        let err = attempts_of(&export, u32::MAX).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_VALUE_OUT_OF_RANGE", 1);
        export.chunk_max_attempts = Some(2);
        assert_eq!(attempts_of(&export, u32::MAX).unwrap(), 2);
    }

    fn minimal_source_config() -> SourceConfig {
        SourceConfig {
            source_type: SourceType::Postgres,
            url: Some("postgresql://localhost/test".into()),
            url_env: None,
            url_file: None,
            url_secret: None,
            host: None,
            port: None,
            user: None,
            password: None,
            password_env: None,
            password_secret: None,
            database: None,
            environment: None,
            tuning: None,
            tls: None,
            mongo: None,
            columns_from: None,
        }
    }

    fn minimal_config() -> Config {
        Config {
            source: minimal_source_config(),
            exports: vec![],
            notifications: None,
            parallel_exports: false,
            parallel_export_processes: false,
            load: None,
        }
    }

    fn minimal_export() -> ExportConfig {
        ExportConfig {
            compression: CompressionType::Zstd,
            destination: DestinationConfig {
                destination_type: DestinationType::Local,
                path: Some("./out".into()),
                ..Default::default()
            },
            ..crate::config::sample_export("test_export")
        }
    }

    /// The plan of the one export of a config file whose export body is `export`, built under `params`.
    fn planned(dir: &Path, export: &str, params: &[(&str, &str)]) -> ResolvedRunPlan {
        let path = dir.join("rivet.yaml");
        let yaml = format!(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n\
             \x20 - name: orders\n{export}\n    mode: incremental\n    cursor_column: id\n\
             \x20   format: parquet\n    destination: {{ type: local, path: ./out }}\n"
        );
        std::fs::write(&path, yaml).unwrap();
        let params: BTreeMap<String, String> = params
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let params = (!params.is_empty()).then_some(&params);
        let config = Config::load_with_params(path.to_str().unwrap(), params)
            .unwrap_or_else(|e| panic!("fixture must load: {e:#}"));
        build_plan(&no_sessions(), &config, &config.exports[0], dir, params).expect("plan")
    }

    /// The destination part of the progress identity is the destination as written (a relative local path as `Config::load` anchors it).
    #[test]
    fn a_dated_destination_enters_the_progress_identity_as_written() {
        let dir = tempfile::tempdir().unwrap();
        let plain = planned(dir.path(), "    table: orders", &[]);
        assert_eq!(plain.destination_written, None);
        let landing = plain.progress_key().landing;
        let anchored = format!("file://{}", dir.path().join("out").display());
        assert_eq!(
            landing.destination, anchored,
            "anchored to the config's directory"
        );
        assert_eq!(landing.format, "parquet");
        let sealed = serde_json::to_value(&plain).unwrap();
        assert!(sealed.get("destination_written").is_none(), "{sealed}");

        let path = dir.path().join("rivet.yaml");
        let mut config = Config::load_with_params(path.to_str().unwrap(), None).unwrap();
        config.exports[0].destination = DestinationConfig {
            destination_type: DestinationType::S3,
            bucket: Some("b".into()),
            prefix: Some("runs/{date}/{export}/".into()),
            ..Default::default()
        };
        let dated = build_plan(
            &no_sessions(),
            &config,
            &config.exports[0],
            dir.path(),
            None,
        )
        .expect("plan");
        let today = chrono::Utc::now().format("%Y-%m-%d");
        let resolved = format!("s3://b/runs/{today}/orders/");
        assert_eq!(dated.destination.uri(), resolved);
        let written = "s3://b/runs/{date}/{export}/";
        assert_eq!(dated.destination_written.as_deref(), Some(written));
        assert_eq!(dated.progress_key().landing.destination, written);

        let mut sealed = serde_json::to_value(&dated).unwrap();
        let reread: ResolvedRunPlan = serde_json::from_value(sealed.clone()).unwrap();
        assert_eq!(reread.progress_key().landing.destination, written);
        sealed
            .as_object_mut()
            .unwrap()
            .remove("destination_written");
        let before_the_field: ResolvedRunPlan = serde_json::from_value(sealed).unwrap();
        assert_eq!(
            before_the_field.progress_key().landing.destination,
            resolved
        );
    }

    /// A destination spelled through `${VAR}` enters the progress identity by its value.
    #[test]
    fn a_destination_from_a_variable_enters_the_progress_identity_by_its_value() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        let yaml = "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n\
                    \x20 - name: orders\n    table: orders\n    mode: incremental\n    cursor_column: id\n\
                    \x20   format: parquet\n    destination: { type: local, path: \"${out}/orders\" }\n";
        std::fs::write(&path, yaml).unwrap();
        let delivered_to = |out: &str| {
            let params = BTreeMap::from([("out".to_string(), out.to_string())]);
            let config = Config::load_with_params(path.to_str().unwrap(), Some(&params)).unwrap();
            let export = &config.exports[0];
            let plan = build_plan(&no_sessions(), &config, export, dir.path(), None);
            plan.expect("plan").progress_key().landing.destination
        };
        assert_eq!(delivered_to("/a"), "file:///a/orders");
        assert_eq!(delivered_to("/b"), "file:///b/orders");
    }

    /// The rows part of the progress identity is the query as written.
    #[test]
    fn a_placeholder_value_is_not_part_of_the_progress_identity_and_the_query_text_is() {
        let dir = tempfile::tempdir().unwrap();
        let rows = |export: &str, params: &[(&str, &str)]| {
            let plan = planned(dir.path(), export, params);
            (plan.progress_key().population, plan)
        };
        let inline = "    query: \"SELECT id FROM ${t} WHERE region = '${region}'\"";
        let (eu, eu_plan) = rows(inline, &[("t", "orders"), ("region", "eu")]);
        let (us, us_plan) = rows(inline, &[("t", "orders"), ("region", "us")]);
        assert_eq!(eu, "from ?{t} where region = '${region}'");
        assert_eq!(eu, us, "another value of the placeholder is the same rows");
        assert_eq!(
            eu_plan.base_query,
            "SELECT id FROM orders WHERE region = 'eu'"
        );
        assert_eq!(
            us_plan.base_query,
            "SELECT id FROM orders WHERE region = 'us'"
        );
        assert_eq!(
            eu_plan.query_template.as_deref(),
            Some("SELECT id FROM ${t} WHERE region = '${region}'")
        );
        assert_eq!(
            eu_plan.progress_key().stream,
            "orders",
            "the stream is the relation read"
        );
        let (other_table, _) = rows(inline, &[("t", "archive"), ("region", "eu")]);
        assert_eq!(other_table, eu, "the relation is the stream's to compare");
        assert_eq!(
            planned(dir.path(), inline, &[("t", "archive"), ("region", "eu")])
                .progress_key()
                .stream,
            "archive"
        );

        let edited = "    query: \"SELECT id FROM ${t} WHERE region = '${region}' AND id > 0\"";
        let (edited, _) = rows(edited, &[("t", "orders"), ("region", "eu")]);
        assert_ne!(edited, eu, "an edit of the text around a placeholder");

        let flow = format!("{inline}\n    meta_columns: {{ exported_at: ${{flag}} }}");
        let params = [("t", "orders"), ("region", "eu"), ("flag", "true")];
        let (in_flow, _) = rows(&flow, &params);
        assert_eq!(
            in_flow, eu,
            "a placeholder inside a flow collection elsewhere in the file"
        );

        let plain = "    query: \"SELECT id FROM orders WHERE region = 'eu'\"";
        let (literal, literal_plan) = rows(plain, &[]);
        assert_eq!(literal, "from ? where region = 'eu'");
        assert_eq!(literal_plan.query_template, None);
        let sealed = serde_json::to_string(&literal_plan).unwrap();
        assert!(
            !sealed.contains("query_template"),
            "a plan with no placeholder serializes as before"
        );

        let before: ResolvedRunPlan = {
            let mut sealed = serde_json::to_value(&eu_plan).unwrap();
            sealed.as_object_mut().unwrap().remove("query_template");
            serde_json::from_value(sealed).expect("a plan sealed before the field")
        };
        assert_eq!(
            before.progress_key().population,
            "from ? where region = 'eu'",
            "a plan sealed before the field compares its substituted query, as it did"
        );

        std::fs::write(
            dir.path().join("q.sql"),
            "SELECT id FROM orders WHERE region = '${region}';\n",
        )
        .unwrap();
        let (file_eu, file_plan) = rows("    query_file: q.sql", &[("region", "eu")]);
        let (file_us, _) = rows("    query_file: q.sql", &[("region", "us")]);
        assert_eq!(file_eu, "from ? where region = '${region}'");
        assert_eq!(file_eu, file_us);
        assert_eq!(
            file_plan.base_query,
            "SELECT id FROM orders WHERE region = 'eu'"
        );

        let (table, table_plan) = rows("    table: orders", &[]);
        assert_eq!(table, "from ?");
        assert_eq!(table_plan.query_template, None);
    }

    /// A split unit's key window bounds the query as written as it bounds the query that runs.
    #[test]
    fn a_split_window_bounds_the_query_as_written_too() {
        let dir = tempfile::tempdir().unwrap();
        let inline = "    query: \"SELECT id FROM orders WHERE region = '${region}'\"";
        let whole = planned(dir.path(), inline, &[("region", "eu")]);
        let path = dir.path().join("rivet.yaml");
        let params: BTreeMap<String, String> = [("region".to_string(), "eu".to_string())].into();
        let config = Config::load_with_params(path.to_str().unwrap(), Some(&params)).unwrap();
        let mut unit = config.exports[0].clone();
        unit.split = Some(crate::config::SplitSynth {
            parent: "orders".into(),
            key_column: "id".into(),
            lo: Some("10".into()),
            hi: None,
        });
        let plan =
            build_plan(&no_sessions(), &config, &unit, dir.path(), Some(&params)).expect("plan");
        let template = plan.query_template.as_deref().expect("a placeholder");
        assert!(template.contains("'${region}'"), "{template}");
        assert_eq!(
            template.replace("${region}", "eu"),
            &*plan.base_query,
            "the template is the bounded query with its placeholder in place"
        );
        assert_ne!(
            plan.progress_key().population,
            whole.progress_key().population
        );
    }

    /// A CDC table's change parts are budgeted only when its change log is itself partitioned (`log_view`), per table, and only for a column partition.
    #[test]
    fn cdc_parts_are_budgeted_only_under_a_partitioned_change_log() {
        let cfg = |layout: &str| {
            Config::from_yaml(&format!(
                "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\nexports:\n\
                 \x20 - name: cdc\n    tables: [orders, customers]\n    mode: cdc\n    format: parquet\n\
                 \x20   cdc: {{ checkpoint: ./c.ckpt }}\n    destination: {{ type: gcs, bucket: b, prefix: cdc/ }}\n\
                 \x20   load: {{ tables: {{ orders: {{ partition: {{ column: created_at, granularity: day }} }} }} }}\n\
                 load:\n  target: bigquery\n  project: p\n  dataset: d\n  layout: {layout}\n"
            ))
            .unwrap_or_else(|e| panic!("fixture must load: {e:#}"))
        };
        let log = cfg("log_view");
        let r = cdc_partition_rollover(&log, &log.exports[0], "orders").expect("log_view budgets");
        assert_eq!((r.column.as_str(), r.cap), ("created_at", 4000));
        assert!(
            cdc_partition_rollover(&log, &log.exports[0], "customers").is_none(),
            "a table with no partition is not budgeted"
        );
        let buf = cfg("base_buffer");
        assert!(
            cdc_partition_rollover(&buf, &buf.exports[0], "orders").is_none(),
            "a base-and-buffer buffer takes no partition, so its parts are not cut"
        );
    }

    /// A multiplex stream's per-table `load.tables.<name>.partition` must reach the WRITER of that table's baseline leg, not only the load.
    #[test]
    fn a_per_table_partition_reaches_the_writer_of_that_tables_baseline_leg() {
        let cfg = Config::from_yaml(
            "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\nexports:\n\
             \x20 - name: cdc\n    tables: [orders, customers]\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: { checkpoint: ./c.ckpt }\n    destination: { type: gcs, bucket: b, prefix: cdc/ }\n\
             \x20   load: { tables: { orders: { partition: { column: created_at, granularity: day } } } }\n\
             load:\n  target: bigquery\n  project: p\n  dataset: d\n",
        )
        .unwrap_or_else(|e| panic!("fixture must load: {e:#}"));
        let leg = |table: &str| ExportConfig {
            snapshot_label: Some(table.into()),
            ..cfg.exports[0].clone()
        };
        let orders = partition_rollover_of(&cfg, &leg("orders")).expect("orders is budgeted");
        assert_eq!(
            (orders.column.as_str(), orders.granularity, orders.cap),
            ("created_at", crate::config::load::Granularity::Day, 4000)
        );
        assert!(
            partition_rollover_of(&cfg, &leg("customers")).is_none(),
            "customers declares no partition at any layer"
        );
    }

    /// The rule `rivet check` and `rivet plan` now share, in every direction.
    #[test]
    fn chunked_without_table_names_the_reason_and_spares_the_fast_path() {
        let base = || ExportConfig {
            mode: crate::config::ExportMode::Chunked,
            table: None,
            query: Some("SELECT * FROM t".into()),
            ..minimal_export()
        };

        let mut ok = base();
        ok.chunk_column = Some("id".into());
        assert_eq!(chunked_without_table_error(&ok), None);

        let mut with_table = base();
        with_table.table = Some("public.t".into());
        with_table.query = None;
        with_table.chunk_by_key = Some("id".into());
        assert_eq!(chunked_without_table_error(&with_table), None);

        let mut by_key = base();
        by_key.chunk_by_key = Some("id".into());
        let m = chunked_without_table_error(&by_key).expect("chunk_by_key needs a relation");
        assert!(m.contains("chunk_by_key"), "{m}");

        let mut budget = base();
        budget.chunk_column = Some("id".into());
        budget.chunk_size_memory_mb = Some(64);
        let m = chunked_without_table_error(&budget).expect("a budget needs a row width");
        assert!(m.contains("chunk_size_memory_mb"), "{m}");

        let bare = base();
        let m = chunked_without_table_error(&bare).expect("no column, no table, no plan");
        assert!(m.contains("chunk_column"), "{m}");
    }

    /// MySQL's own "table doesn't exist" when `missing`, else an error that names no relation.
    fn failure(missing: bool) -> anyhow::Error {
        match missing {
            true => crate::error::server_said(
                Some(crate::error::AbsentObject::Relation),
                crate::error::retry::PERMANENT,
                "Table 'rivet.t' doesn't exist",
            ),
            false => anyhow::Error::uncoded(std::io::Error::other("the read failed")),
        }
    }

    /// A held connection whose catalog shows nothing and whose one-row read fails, as a missing relation or otherwise.
    fn empty_catalog(missing: bool, readable: bool) -> ScriptedSource {
        ScriptedSource::default().scalar_with(move |_| match readable {
            true => Ok(Some("1".into())),
            false => Err(failure(missing)),
        })
    }

    /// Only an explicit range-sliced `chunk_column:` plans past a failed introspection, and never past a missing table.
    #[test]
    fn only_a_range_sliced_chunk_column_plans_past_a_failed_probe() {
        let failed = anyhow::Error::uncoded(std::io::Error::other("the probe failed"));
        let mut sliced = minimal_export();
        sliced.chunk_column = Some("id".into());
        assert!(plans_on_the_column(&sliced, &failed));
        let missing = crate::error::coded(crate::error::codes::SOURCE_TABLE_NOT_FOUND, "gone");
        assert!(!plans_on_the_column(&sliced, &missing));
        let mut keyed = sliced.clone();
        keyed.chunk_by_key = Some("id".into());
        assert!(!plans_on_the_column(&keyed, &failed));
        let mut budgeted = sliced.clone();
        budgeted.chunk_size_memory_mb = Some(64);
        assert!(!plans_on_the_column(&budgeted, &failed));
        assert!(!plans_on_the_column(&minimal_export(), &failed));
    }

    /// A `query:` export's `chunk_column` warns that its type is unchecked only when it is range-sliced, not when `chunk_by_days` windows it.
    #[test]
    fn only_a_range_sliced_query_chunk_column_warns_that_its_type_is_unchecked() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let tuning = SourceTuning::from_config(None);
        let warned = |name: &str, days: Option<u32>| {
            let mut export = minimal_export();
            export.name = name.into();
            export.mode = ExportMode::Chunked;
            export.table = None;
            export.query = Some("SELECT * FROM t".into());
            export.chunk_column = Some("id".into());
            export.chunk_by_days = days;
            let plan =
                resolve_chunked_strategy(None, &no_sessions(), &minimal_config(), &export, &tuning);
            assert!(plan.is_ok(), "{name}: {plan:?}");
            captured_warnings_mentioning(&format!(
                "export '{name}': chunk_column 'id' is range-sliced"
            ))
        };
        assert_eq!(warned("unchecked_sliced", None).len(), 1);
        assert!(warned("unchecked_by_days", Some(7)).is_empty());
    }

    /// An introspection error is SOURCE_TABLE_NOT_FOUND only when the source names it missing and the one-row read of the table fails the same way; a table the read reaches keeps the error.
    #[test]
    fn an_absent_relation_is_refused_as_not_found_and_another_error_is_kept() {
        let export = minimal_export();
        let code = |probe_missing: bool, read_missing: bool, readable: bool| {
            let mut src = empty_catalog(read_missing, readable);
            let pg = SqlEngine::Postgres;
            let err = absent_or(&mut src, pg, failure(probe_missing), &export, "t");
            let missing = crate::source::names_a_missing_relation(&err);
            (crate::error::code_of(&err).map(|c| c.id), missing)
        };
        assert_eq!(
            code(true, true, false),
            (Some("RIVET_SOURCE_TABLE_NOT_FOUND"), true)
        );
        assert_eq!(
            code(true, false, true),
            (Some("RIVET_PLAN_SOURCE_UNREADABLE"), false),
            "a table the search_path reaches is not missing"
        );
        assert_eq!(
            code(true, false, false),
            (Some("RIVET_PLAN_SOURCE_UNREADABLE"), false),
            "a read failing for another reason does not make the table missing"
        );
        assert_eq!(code(false, false, false), (None, false));
    }

    /// An empty catalog over an absent relation fails with the engine's error; any other failure of the read, or a catalog that shows a key, keeps the plan's verdict.
    #[test]
    fn only_an_absent_relation_behind_an_empty_catalog_fails_the_plan() {
        let empty = crate::source::TableIntrospection::default();
        let pg = SqlEngine::Postgres;
        let mut absent = empty_catalog(true, false);
        assert!(confirm_relation_exists(&mut absent, pg, "t", &empty).is_err());
        let mut flaky = empty_catalog(false, false);
        assert!(confirm_relation_exists(&mut flaky, pg, "t", &empty).is_ok());
        assert!(!flaky.seen_sql.is_empty());
        let keyed = crate::source::TableIntrospection {
            keyset_keys: vec!["id".into()],
            ..Default::default()
        };
        let mut untouched = empty_catalog(true, false);
        assert!(confirm_relation_exists(&mut untouched, pg, "t", &keyed).is_ok());
        assert!(
            untouched.seen_sql.is_empty(),
            "a catalog that shows a key is not probed"
        );
    }

    /// A held connection whose catalog says `id` is the only keyset key.
    fn catalog_probe() -> ScriptedSource {
        ScriptedSource::over(ScriptedCatalog::default().mapping(vec![
            crate::types::TypeMapping::from_source(
                &crate::types::SourceColumn::simple("id", "int8", false),
                crate::types::RivetType::Int64,
            ),
        ]))
        .introspect_with(|_| {
            Ok(crate::source::TableIntrospection {
                keyset_keys: vec!["id".into()],
                row_estimate: 10,
                ..Default::default()
            })
        })
        .scalar_with(|sql| {
            assert!(sql.contains("COUNT(*)"), "the planner probes only {sql}");
            Ok(Some("10".into()))
        })
    }

    /// A held connection whose catalog offers one unique key `k` of the delivered type under test.
    struct KeyedCatalog {
        mapping: crate::types::TypeMapping,
        single_int_pk: Option<String>,
        wider: Option<crate::source::keyset_key::Wider>,
        row_estimate: i64,
        rows: i64,
    }

    impl KeyedCatalog {
        fn of(rivet_type: crate::types::RivetType, row_estimate: i64) -> Self {
            Self {
                mapping: crate::types::TypeMapping::from_source(
                    &crate::types::SourceColumn::simple("k", "native", false),
                    rivet_type,
                ),
                single_int_pk: None,
                wider: None,
                row_estimate,
                rows: row_estimate,
            }
        }

        /// The source answering from this catalog.
        fn build(self) -> ScriptedSource {
            let introspection = crate::source::TableIntrospection {
                keyset_keys: vec!["k".into()],
                single_int_pk: self.single_int_pk.clone(),
                declared_wider: self
                    .wider
                    .map(|w| ("k".to_string(), w))
                    .into_iter()
                    .collect(),
                row_estimate: self.row_estimate,
                ..Default::default()
            };
            let rows = self.rows;
            ScriptedSource::over(ScriptedCatalog::default().mapping(vec![self.mapping]))
                .introspect_with(move |_| Ok(introspection.clone()))
                .scalar_with(move |sql| {
                    let cap = ["LIMIT ", "TOP (", "FIRST "]
                        .iter()
                        .find_map(|marker| sql.split_once(marker))
                        .and_then(|(_, rest)| {
                            rest.chars()
                                .take_while(char::is_ascii_digit)
                                .collect::<String>()
                                .parse::<i64>()
                                .ok()
                        })
                        .expect("a bounded count names its cap");
                    Ok(Some(rows.min(cap).to_string()))
                })
        }
    }

    fn plan_keyed(
        source_type: SourceType,
        catalog: KeyedCatalog,
        explicit_key: bool,
    ) -> Result<ResolvedRunPlan> {
        let mut catalog = catalog.build();
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.query = None;
        export.table = Some("t".into());
        export.chunk_column = None;
        export.chunk_by_key = explicit_key.then(|| "k".into());
        let mut cfg = minimal_config();
        cfg.source.source_type = source_type;
        cfg.source.url = Some(
            match source_type {
                SourceType::Postgres => "postgresql://u@127.0.0.1:1/db",
                SourceType::Mysql => "mysql://u@127.0.0.1:1/db",
                SourceType::Mssql => "mssql://u@127.0.0.1:1/db",
                SourceType::Oracle | SourceType::Mongo => "oracle://u@127.0.0.1:1/db",
            }
            .into(),
        );
        build_plan_on(
            Some(&mut catalog),
            &no_sessions(),
            &cfg,
            &export,
            Path::new("."),
            false,
            false,
            false,
            None,
        )
    }

    fn keyset_key_of(plan: &ResolvedRunPlan) -> Option<String> {
        match &plan.strategy {
            ExtractionStrategy::Keyset(k) => Some(format!("{}:{}", k.key_column, k.chunk_size)),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::TimeWindow { .. } => None,
        }
    }

    fn keys_after_probe(
        source_type: SourceType,
        catalog: KeyedCatalog,
        export: &ExportConfig,
    ) -> (Vec<String>, Vec<String>) {
        let mut catalog = catalog.build();
        let introspection = introspect_table(
            &mut catalog,
            source_type,
            crate::sql::TableName::written("t"),
            export,
        )
        .expect("the catalog probe answers");
        (introspection.keyset_keys, catalog.catalog.seen_queries)
    }

    fn chunked_by(chunk_by_key: Option<&[&str]>, chunk_column: Option<&str>) -> ExportConfig {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.query = None;
        export.table = Some("t".into());
        export.chunk_column = chunk_column.map(Into::into);
        export.chunk_by_key = chunk_by_key.map(|cols| {
            crate::config::ChunkKey::new(cols.iter().map(|c| c.to_string()).collect())
                .expect("a key")
        });
        export
    }

    /// The catalog probe checks the offered keys against the delivered types exactly when the keyset will page by a single-column key.
    #[test]
    fn the_catalog_probe_checks_the_offered_keys_only_when_the_keyset_pages_by_a_single_key() {
        use crate::types::RivetType;
        let unusable = || KeyedCatalog::of(RivetType::Bool, 10);
        let kept = vec!["k".to_string()];
        let none: Vec<String> = Vec::new();

        let named = chunked_by(Some(&["k"]), Some("id"));
        for source in [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle,
        ] {
            assert_eq!(
                keys_after_probe(source, unusable(), &named).0,
                none,
                "{source:?} named"
            );
        }

        let auto = chunked_by(None, None);
        assert_eq!(
            keys_after_probe(SourceType::Mysql, unusable(), &auto).0,
            none
        );
        assert_eq!(
            keys_after_probe(SourceType::Postgres, unusable(), &auto).0,
            kept
        );
        assert_eq!(
            keys_after_probe(SourceType::Mssql, unusable(), &auto).0,
            kept
        );
        assert_eq!(
            keys_after_probe(SourceType::Oracle, unusable(), &auto).0,
            kept
        );

        let with_column = chunked_by(None, Some("id"));
        assert_eq!(
            keys_after_probe(SourceType::Mysql, unusable(), &with_column).0,
            kept
        );

        let mut with_pk = unusable();
        with_pk.single_int_pk = Some("id".into());
        assert_eq!(keys_after_probe(SourceType::Mysql, with_pk, &auto).0, kept);

        let composite = chunked_by(Some(&["k", "x"]), None);
        assert_eq!(
            keys_after_probe(SourceType::Postgres, unusable(), &composite).0,
            kept
        );
    }

    /// The probe reads the delivered types from the export's own select, or from the whole table when it has none.
    #[test]
    fn the_catalog_probe_reads_the_types_the_export_delivers() {
        use crate::types::RivetType;
        let whole = chunked_by(Some(&["k"]), None);
        let (_, queries) = keys_after_probe(
            SourceType::Postgres,
            KeyedCatalog::of(RivetType::Int64, 10),
            &whole,
        );
        assert_eq!(queries, vec!["SELECT * FROM t".to_string()]);

        let mut selected = chunked_by(Some(&["k"]), None);
        selected.table_select = Some(crate::sql::Statement::in_test("SELECT k FROM t WHERE live"));
        let (_, queries) = keys_after_probe(
            SourceType::Postgres,
            KeyedCatalog::of(RivetType::Int64, 10),
            &selected,
        );
        assert_eq!(queries, vec!["SELECT k FROM t WHERE live".to_string()]);
    }

    /// A key `columns:` declares a type it is not sorted by is no candidate, and is asked about under its own type too.
    #[test]
    fn a_key_declared_out_of_its_own_order_is_no_candidate() {
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let introspection = crate::source::TableIntrospection {
            keyset_keys: vec!["k".into()],
            row_estimate: 10,
            ..Default::default()
        };
        let mut export = chunked_by(Some(&["k"]), None);
        export.columns = [("k".to_string(), "int64".to_string())].into();
        let catalog = ScriptedCatalog::default().mapping_with(|_, declared| {
            let held = declared.get("k").cloned().unwrap_or(RivetType::Text);
            let column = SourceColumn::simple("k", "varchar", false);
            Ok(vec![TypeMapping::from_source(&column, held)])
        });
        let mut src = ScriptedSource::over(catalog)
            .introspect_with(move |_| Ok(introspection.clone()))
            .scalar_with(|_| Ok(Some("1".into())));
        let table = crate::sql::TableName::written("t");
        let got = introspect_table(&mut src, SourceType::Mysql, table, &export).unwrap();
        assert!(got.keyset_keys.is_empty());
        assert!(
            got.refused_keyset_key("k")
                .unwrap()
                .starts_with("holds text")
        );
        assert_eq!(src.catalog.seen_queries.len(), 2);
    }

    /// A composite key reads the primary key and the columns a tuple cursor can advance.
    #[test]
    fn a_composite_key_reads_the_columns_a_tuple_cursor_can_advance() {
        use crate::types::RivetType;
        let composite = chunked_by(Some(&["k", "x"]), None);
        for (rivet_type, advances) in [(RivetType::Int64, true), (RivetType::Bool, false)] {
            let mut catalog = KeyedCatalog::of(rivet_type.clone(), 10).build();
            let introspection = introspect_table(
                &mut catalog,
                SourceType::Postgres,
                crate::sql::TableName::written("t"),
                &composite,
            )
            .expect("the catalog probe answers");
            assert_eq!(
                introspection.tuple_cursor_columns,
                if advances {
                    vec!["k".to_string()]
                } else {
                    Vec::new()
                },
                "{rivet_type:?}"
            );
            assert_eq!(
                catalog.catalog.seen_queries,
                vec!["SELECT * FROM t".to_string()]
            );
        }
    }

    /// A keyset key the reader cannot advance is refused by code on one chunk and on many, auto-picked or named.
    #[test]
    fn a_keyset_key_the_cursor_cannot_advance_is_refused_whatever_the_table_size() {
        use crate::types::{RivetType, TimeUnit};
        let unusable = [
            (SourceType::Mysql, RivetType::Binary, "is binary"),
            (SourceType::Mysql, RivetType::Bool, "is a boolean"),
            (
                SourceType::Mysql,
                RivetType::Time {
                    unit: TimeUnit::Microsecond,
                },
                "is a time of day",
            ),
            (
                SourceType::Mysql,
                RivetType::Decimal {
                    precision: 18,
                    scale: 2,
                },
                "is a decimal",
            ),
            (SourceType::Postgres, RivetType::Binary, "is binary"),
            (SourceType::Mysql, RivetType::Json, "is JSON"),
            (SourceType::Mssql, RivetType::Bool, "is a boolean"),
        ];
        for (source, t, cause) in unusable {
            for rows in [10, 5_000_000] {
                for explicit in [true, false] {
                    if !explicit && source != SourceType::Mysql {
                        continue;
                    }
                    let err = plan_keyed(source, KeyedCatalog::of(t.clone(), rows), explicit)
                        .expect_err(&format!("{source:?} {t:?} rows={rows} explicit={explicit}"));
                    crate::error::assert_coded(&err, "RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1);
                    let text = format!("{err:#}");
                    assert!(text.contains(cause), "{text}");
                    assert!(text.contains("or use `mode: full`"), "{text}");
                    if explicit {
                        let remedy = source.keyset_rules().remedy;
                        assert!(text.contains(remedy), "{text}");
                    }
                }
            }
        }
    }

    /// The refusal shown in `docs/modes/chunked.md` is the text the planner prints.
    #[test]
    fn the_documented_keyset_key_refusal_is_the_one_the_planner_prints() {
        use crate::types::RivetType;
        let mut introspection = crate::source::TableIntrospection {
            keyset_keys: vec!["payload".into()],
            row_estimate: 10,
            ..Default::default()
        };
        introspection.admit_keyset_keys(
            SourceType::Postgres,
            &[crate::types::TypeMapping::from_source(
                &crate::types::SourceColumn::simple("payload", "bytea", false),
                RivetType::Binary,
            )],
            &[],
        );
        let mut export = minimal_export();
        export.name = "events".into();
        export.mode = ExportMode::Chunked;
        export.chunk_column = None;
        export.chunk_by_key = Some("payload".into());
        let err = chunked_strategy_from_introspection(
            SourceType::Postgres,
            &export,
            "app.events",
            3,
            &introspection,
        )
        .unwrap_err();
        let squash = |t: &str| t.split_whitespace().collect::<Vec<_>>().join(" ");
        let docs = squash(include_str!("../../../../docs/modes/chunked.md"));
        assert!(docs.contains(&squash(&err.to_string())), "{err}");
        for engine in [SourceType::Mssql, SourceType::Oracle] {
            let remedy = engine.keyset_rules().remedy;
            let (from, to) = (
                remedy.find('(').expect("an engine remedy carries a clause"),
                remedy
                    .find("), range-chunk")
                    .expect("the clause ends before the next remedy"),
            );
            let clause = squash(&remedy[from..=to]);
            assert!(docs.contains(&clause), "{clause}");
        }
    }

    /// A datetime2(7) key is refused unless the `timestamp_ns` override delivers it in nanoseconds.
    #[test]
    fn a_sub_microsecond_mssql_key_is_refused_until_it_is_delivered_in_nanoseconds() {
        use crate::types::{RivetType, TimeUnit};
        let micro = || RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let mut catalog = KeyedCatalog::of(micro(), 5_000_000);
        catalog.wider = Some(crate::source::keyset_key::Wider::FinerTimestamp);
        let err = plan_keyed(SourceType::Mssql, catalog, true).expect_err("datetime2(7) refused");
        crate::error::assert_coded(&err, "RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1);
        assert!(
            format!("{err:#}").contains("more than 6 fractional-second digits"),
            "{err:#}"
        );

        let mut catalog = KeyedCatalog::of(
            RivetType::Timestamp {
                unit: TimeUnit::Nanosecond,
                timezone: None,
            },
            5_000_000,
        );
        catalog.wider = Some(crate::source::keyset_key::Wider::FinerTimestamp);
        let plan = plan_keyed(SourceType::Mssql, catalog, true).expect("ns override admitted");
        assert_eq!(keyset_key_of(&plan).as_deref(), Some("k:100000"));

        let mut catalog = KeyedCatalog::of(micro(), 5_000_000);
        catalog.wider = None;
        let plan = plan_keyed(SourceType::Mssql, catalog, true).expect("datetime2(6) admitted");
        assert_eq!(keyset_key_of(&plan).as_deref(), Some("k:100000"));
    }

    /// An Oracle key the catalog declares wider is refused whatever `columns:` delivers it as, and the remedy offers no override.
    #[test]
    fn an_oracle_key_the_catalog_declares_wider_is_refused_whatever_it_is_delivered_as() {
        use crate::source::keyset_key::Wider;
        use crate::types::{RivetType, TextForm, TimeUnit};
        let ts = |unit| RivetType::Timestamp {
            unit,
            timezone: None,
        };
        let delivered = [
            RivetType::Int64,
            RivetType::String,
            RivetType::Float64,
            RivetType::Decimal {
                precision: 18,
                scale: 0,
            },
            ts(TimeUnit::Microsecond),
            ts(TimeUnit::Nanosecond),
        ];
        for wider in [Wider::FinerTimestamp, Wider::InexactNumber] {
            for t in delivered.iter().cloned().chain([RivetType::String]) {
                for text in [false, true] {
                    for rows in [10, 5_000_000] {
                        let mut catalog = KeyedCatalog::of(t.clone(), rows);
                        if text {
                            catalog.mapping = catalog.mapping.with_text(TextForm::DecimalPlain);
                        }
                        catalog.wider = Some(wider);
                        let err = plan_keyed(SourceType::Oracle, catalog, true)
                            .expect_err(&format!("{wider:?} {t:?} text={text} rows={rows}"));
                        crate::error::assert_coded(&err, "RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1);
                        let text = format!("{err:#}");
                        assert!(
                            text.contains("whatever type `columns:` delivers it as"),
                            "{text}"
                        );
                        assert!(
                            text.contains(SourceType::Oracle.keyset_rules().remedy),
                            "{text}"
                        );
                        assert!(!text.contains("timestamp_ns"), "{text}");
                    }
                }
            }
        }
    }

    /// A composite Oracle key refuses a finer timestamp at plan time and keeps an inexact NUMBER it always admitted.
    #[test]
    fn a_composite_oracle_key_refuses_a_finer_timestamp_and_keeps_an_inexact_number() {
        use crate::source::keyset_key::Wider;
        use crate::types::{RivetType, TextForm, TimeUnit};
        let composite = chunked_by(Some(&["k", "x"]), None);
        let mut float = KeyedCatalog::of(RivetType::String, 10);
        float.mapping = float.mapping.with_text(TextForm::DecimalPlain);
        float.wider = Some(Wider::InexactNumber);
        let kept = introspect_table(
            &mut float.build(),
            SourceType::Oracle,
            crate::sql::TableName::written("t"),
            &composite,
        )
        .expect("the catalog probe answers");
        assert_eq!(kept.tuple_cursor_columns, vec!["k".to_string()]);

        let mut finer = KeyedCatalog::of(
            RivetType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: None,
            },
            10,
        );
        finer.wider = Some(Wider::FinerTimestamp);
        let refused = introspect_table(
            &mut finer.build(),
            SourceType::Oracle,
            crate::sql::TableName::written("t"),
            &composite,
        )
        .expect("the catalog probe answers");
        assert!(refused.tuple_cursor_columns.is_empty());
    }

    /// The keys the reader already advances plan exactly as they did before the seam.
    #[test]
    fn the_keys_the_cursor_advances_plan_the_keyset_they_always_did() {
        use crate::types::{RivetType, TimeUnit};
        let ts = |unit| RivetType::Timestamp {
            unit,
            timezone: None,
        };
        let admitted = [
            (SourceType::Postgres, RivetType::Int32),
            (SourceType::Postgres, RivetType::Int64),
            (SourceType::Postgres, RivetType::String),
            (SourceType::Postgres, RivetType::Uuid),
            (SourceType::Postgres, RivetType::Date),
            (SourceType::Postgres, RivetType::Enum),
            (SourceType::Postgres, RivetType::Json),
            (SourceType::Postgres, ts(TimeUnit::Microsecond)),
            (SourceType::Mysql, RivetType::Int16),
            (SourceType::Mysql, RivetType::UInt64),
            (SourceType::Mysql, RivetType::String),
            (SourceType::Mysql, RivetType::Date),
            (SourceType::Mysql, ts(TimeUnit::Microsecond)),
            (SourceType::Mssql, RivetType::Int64),
            (SourceType::Mssql, RivetType::Uuid),
            (SourceType::Mssql, ts(TimeUnit::Microsecond)),
            (
                SourceType::Oracle,
                RivetType::Decimal {
                    precision: 30,
                    scale: 0,
                },
            ),
        ];
        for (source, t) in admitted {
            for rows in [10, 5_000_000] {
                for explicit in [true, false] {
                    if !explicit && source != SourceType::Mysql {
                        continue;
                    }
                    let plan = plan_keyed(source, KeyedCatalog::of(t.clone(), rows), explicit)
                        .unwrap_or_else(|e| panic!("{source:?} {t:?} rows={rows}: {e:#}"));
                    let expected = if explicit || rows > 100_000 {
                        Some("k:100000")
                    } else {
                        None
                    };
                    assert_eq!(
                        keyset_key_of(&plan).as_deref(),
                        expected,
                        "{source:?} {t:?} rows={rows} explicit={explicit}"
                    );
                }
            }
        }
    }

    #[test]
    fn the_chunk_planner_asks_a_held_connection_except_on_mongo() {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.query = None;
        export.table = Some("t".into());
        export.chunk_by_key = Some("id".into());
        let mut cfg = minimal_config();
        cfg.source.url = Some("postgresql://u@127.0.0.1:1/db".into());
        let plan = |cfg: &Config| {
            build_plan_on(
                Some(&mut catalog_probe()),
                &no_sessions(),
                cfg,
                &export,
                Path::new("."),
                false,
                false,
                false,
                None,
            )
        };
        let keyset = plan(&cfg).expect("the held connection answers; nothing dials 127.0.0.1:1");
        assert!(
            matches!(keyset.strategy, ExtractionStrategy::Keyset(_)),
            "{:?}",
            keyset.strategy
        );
        cfg.source.source_type = SourceType::Mongo;
        cfg.source.url = Some("mongodb://127.0.0.1:1/db?serverSelectionTimeoutMS=300".into());
        let err = plan(&cfg).expect_err("Mongo cannot be chunk-planned, whatever is held");
        assert!(
            format!("{err:#}").contains(
                "source type 'Mongo' supports `mode: full` (batch) and `mode: cdc` (change streams) (got `mode: chunked`)"
            ),
            "{err:#}"
        );
    }

    /// An unreachable `table:` export with no held connection, planned without a probe.
    fn plan_unreachable(configure: impl Fn(&mut ExportConfig)) -> Result<ResolvedRunPlan> {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.query = None;
        export.table = Some("t".into());
        configure(&mut export);
        let mut cfg = minimal_config();
        cfg.source.url = Some("postgresql://u@127.0.0.1:1/db".into());
        build_plan(&no_sessions(), &cfg, &export, Path::new("."), None)
    }

    #[test]
    fn a_failed_connect_on_an_explicit_chunk_column_still_plans_that_column() {
        let plan = plan_unreachable(|e| e.chunk_column = Some("id".into()))
            .expect("an explicit column survives a probe that cannot even connect");
        match plan.strategy {
            ExtractionStrategy::Chunked(cp) => assert_eq!(cp.column, "id"),
            other @ (ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. }) => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_failed_connect_stays_fatal_when_the_plan_needs_the_probe() {
        let err = plan_unreachable(|e| e.chunk_by_key = Some("id".into()))
            .expect_err("keyset needs the catalog; a dead connection cannot answer");
        assert!(
            format!("{err:#}").contains("introspection probe failed"),
            "{err:#}"
        );
    }

    #[test]
    fn snapshot_plan_from_full_mode() {
        let export = minimal_export();
        let plan = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap();
        assert!(matches!(plan.strategy, ExtractionStrategy::Snapshot));
        assert_eq!(plan.strategy.mode_label(), "full");
        assert_eq!(plan.export_name, "test_export");
        assert_eq!(plan.base_query, "SELECT 1");
        assert!(!plan.validate);
        assert!(!plan.reconcile);
        assert!(!plan.resume);
    }

    #[test]
    fn a_csv_plan_records_no_compression_because_the_csv_writer_applies_none() {
        let mut csv = minimal_export();
        csv.format = crate::config::FormatType::Csv;
        let plan = build_plan(
            &no_sessions(),
            &minimal_config(),
            &csv,
            Path::new("."),
            None,
        )
        .unwrap();
        assert_eq!(plan.compression.label(), "none");
        let parquet = build_plan(
            &no_sessions(),
            &minimal_config(),
            &minimal_export(),
            Path::new("."),
            None,
        )
        .unwrap();
        assert_eq!(parquet.compression.label(), "zstd");
    }

    /// #167 Slice C: a `--split` sub-export's plan restricts `base_query` to its key window `(lo, hi]`, injection-safe, on the base every runner wraps.
    #[test]
    fn split_subexport_plan_bounds_the_base_query_to_its_key_window() {
        let mut mid = minimal_export();
        mid.name = "daily#1".into();
        mid.query = Some("SELECT * FROM t".into());
        mid.split = Some(crate::config::SplitSynth {
            parent: "daily".into(),
            key_column: "id".into(),
            lo: Some("1000".into()),
            hi: Some("2000".into()),
        });
        let plan = build_plan(
            &no_sessions(),
            &minimal_config(),
            &mid,
            Path::new("."),
            None,
        )
        .unwrap();
        assert!(
            plan.base_query.contains("SELECT * FROM t")
                && plan.base_query.contains("> E'1000'")
                && plan.base_query.contains("<= E'2000'"),
            "interior window must bound both sides (PG literal form): {}",
            plan.base_query
        );

        let mut first = mid.clone();
        first.name = "daily#0".into();
        first.split = Some(crate::config::SplitSynth {
            parent: "daily".into(),
            key_column: "id".into(),
            lo: None,
            hi: Some("1000".into()),
        });
        let plan0 = build_plan(
            &no_sessions(),
            &minimal_config(),
            &first,
            Path::new("."),
            None,
        )
        .unwrap();
        assert!(
            plan0.base_query.contains("<= E'1000'") && !plan0.base_query.contains(" > "),
            "first window must have no floor: {}",
            plan0.base_query
        );
    }

    #[test]
    fn incremental_plan_resolves_cursor_column() {
        let mut export = minimal_export();
        export.mode = ExportMode::Incremental;
        export.cursor_column = Some("updated_at".into());
        let plan = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap();
        match &plan.strategy {
            ExtractionStrategy::Incremental(p) => {
                assert_eq!(p.primary_column, "updated_at");
                assert_eq!(p.mode, IncrementalCursorMode::SingleColumn);
            }
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => panic!("expected Incremental"),
        }
        assert_eq!(plan.strategy.mode_label(), "incremental");
    }

    /// The caller's probe connection takes the export's own time limits before it describes anything.
    #[test]
    fn a_plan_puts_the_exports_limits_on_the_probe() {
        let mut export = minimal_export();
        export.tuning = Some(crate::tuning::TuningConfig {
            statement_timeout_s: Some(7),
            lock_timeout_s: Some(3),
            ..Default::default()
        });
        let mut probe = catalog_probe();
        let plan = build_plan_on(
            Some(&mut probe),
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            false,
            false,
            false,
            None,
        )
        .unwrap();
        let limits = crate::tuning::StatementLimits {
            statement_timeout_s: 7,
            question_timeout_s: 7,
            lock_timeout_s: 3,
        };
        assert_eq!(probe.seen_limits, Some(limits));
        assert_eq!(plan.tuning.limits(), limits);
    }

    /// A failed introspection keeps its retry verdict under the plan's code, and one stopped at the statement limit stays that stop.
    #[test]
    fn a_failed_introspection_keeps_what_the_failure_was() {
        use crate::error::retry::classify_error;
        let reset =
            || anyhow::Error::uncoded(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        let coded = unreadable_introspection(reset(), &minimal_export());
        assert_eq!(
            crate::error::code_of(&coded).map(|c| c.id),
            Some("RIVET_PLAN_SOURCE_UNREADABLE")
        );
        assert!(classify_error(&reset()).is_transient());
        assert!(classify_error(&coded).is_transient());
        let over = crate::error::StatementDurationTimeout::mssql(2).into();
        let kept = unreadable_introspection(over, &minimal_export());
        assert!(!format!("{kept:#}").contains("introspection probe failed"));
        let gone = crate::error::coded(crate::error::codes::SOURCE_TABLE_NOT_FOUND, "gone");
        let kept = unreadable_introspection(gone, &minimal_export());
        assert!(!format!("{kept:#}").contains("introspection probe failed"));
    }

    #[test]
    fn chunked_plan_resolves_all_fields() {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.chunk_column = Some("id".into());
        export.chunk_size = 50_000;
        export.parallel = 4;
        export.chunk_checkpoint = true;
        export.chunk_max_attempts = Some(5);
        let plan = build_plan_on(
            None,
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            true,
            false,
            false,
            None,
        )
        .unwrap();
        match &plan.strategy {
            ExtractionStrategy::Chunked(cp) => {
                assert_eq!(cp.column, "id");
                assert_eq!(cp.chunk_size, 50_000);
                assert_eq!(cp.parallel, 4);
                assert!(cp.checkpoint);
                assert_eq!(cp.max_attempts, 5);
            }
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => panic!("expected Chunked"),
        }
        assert_eq!(plan.strategy.mode_label(), "chunked");
        assert!(plan.validate);
    }

    #[test]
    fn chunked_max_attempts_defaults_from_tuning() {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.chunk_column = Some("id".into());
        let plan = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap();
        match &plan.strategy {
            ExtractionStrategy::Chunked(cp) => assert_eq!(cp.max_attempts, 4),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => panic!("expected Chunked"),
        }
    }

    #[test]
    fn chunk_by_key_conflicts_with_chunk_column() {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.chunk_by_key = Some("uuid".into());
        export.chunk_column = Some("id".into());
        let err = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap_err();
        let msg = format!("{:#}", err);
        assert!(msg.contains("mutually exclusive"), "got: {msg}");
    }

    #[test]
    fn chunk_by_key_without_table_requires_table_shortcut() {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.chunk_by_key = Some("uuid".into());
        export.table = None;
        export.chunk_column = None;
        let err = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap_err();
        let msg = format!("{:#}", err);
        assert!(
            msg.contains("table:") && msg.contains("chunk_by_key"),
            "should require the table shortcut to verify the index, got: {msg}"
        );
    }

    #[test]
    fn cdc_export_plan_gives_a_friendly_message_not_an_internal_invariant() {
        let mut export = minimal_export();
        export.mode = ExportMode::Cdc;
        let err = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap_err();
        let msg = format!("{:#}", err);
        assert!(
            msg.contains("no batch plan") && msg.contains("rivet run"),
            "must point the user at `rivet run`, got: {msg}"
        );
        assert!(
            !msg.contains("internal routing error"),
            "must not leak the internal invariant, got: {msg}"
        );
    }

    #[test]
    fn chunked_without_column_or_table_returns_explicit_error() {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.chunk_column = None;
        export.table = None;
        let err = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("chunked mode requires 'chunk_column'")
                && msg.contains("`table:` shortcut"),
            "expected actionable error about table: shortcut; got: {msg}"
        );
    }

    #[test]
    fn chunked_explicit_column_skips_auto_resolve_and_no_db_call() {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.chunk_column = Some("explicit_pk".into());
        export.table = None;
        export.query = Some("SELECT explicit_pk, v FROM something".into());
        let plan = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .expect("explicit chunk_column must short-circuit auto-resolve");
        match &plan.strategy {
            ExtractionStrategy::Chunked(cp) => assert_eq!(cp.column, "explicit_pk"),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => panic!("expected Chunked"),
        }
    }

    #[test]
    fn explicit_non_integer_chunk_column_is_refused_not_silently_range_sliced() {
        use crate::config::SourceType;
        let i = intro(Some("id"), &["id"], 1_000_000, Some(100), &["id"]);

        let mut bad = chunked_export();
        bad.chunk_column = Some("amount".into());
        let err =
            chunked_strategy_from_introspection(SourceType::Postgres, &bad, "public.t", 3, &i)
                .unwrap_err();
        assert!(
            err.to_string().contains("not an integer-family column"),
            "a non-integer chunk_column must be refused, not silently range-sliced: {err}"
        );

        let mut good = chunked_export();
        good.chunk_column = Some("id".into());
        assert!(
            matches!(
                chunked_strategy_from_introspection(SourceType::Postgres, &good, "public.t", 3, &i),
                Ok((ExtractionStrategy::Chunked(_), None))
            ),
            "an integer chunk_column must still resolve"
        );
    }

    #[test]
    fn an_oracle_keyset_refusal_lists_only_the_types_oracle_can_key() {
        use crate::config::SourceType;
        let i = intro(None, &["id"], 1_000_000, Some(100), &[]);
        let mut e = chunked_export();
        e.chunk_by_key = Some("ts".into());
        let ora = chunked_strategy_from_introspection(SourceType::Oracle, &e, "T", 3, &i)
            .unwrap_err()
            .to_string();
        assert!(
            ora.contains("on Oracle: integer NUMBER") && !ora.contains("float / string"),
            "{ora}"
        );
        let pg = chunked_strategy_from_introspection(SourceType::Postgres, &e, "t", 3, &i)
            .unwrap_err()
            .to_string();
        assert!(
            pg.contains("integer / float / string / timestamp / date / uuid"),
            "{pg}"
        );
    }

    #[test]
    fn chunked_size_memory_mb_without_table_errors_with_hint() {
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.chunk_column = Some("id".into());
        export.chunk_size_memory_mb = Some(256);
        export.table = None;
        let err = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("chunk_size_memory_mb") && msg.contains("`table:` shortcut"),
            "expected actionable error mentioning chunk_size_memory_mb + table:; got: {msg}"
        );
    }

    #[test]
    fn time_window_plan_resolves_column_and_days() {
        let mut export = minimal_export();
        export.mode = ExportMode::TimeWindow;
        export.time_column = Some("created_at".into());
        export.time_column_type = TimeColumnType::Unix;
        export.days_window = Some(30);
        let plan = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap();
        match &plan.strategy {
            ExtractionStrategy::TimeWindow {
                column,
                column_type,
                days_window,
            } => {
                assert_eq!(column, "created_at");
                assert_eq!(*column_type, TimeColumnType::Unix);
                assert_eq!(*days_window, 30);
            }
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::Keyset(_) => panic!("expected TimeWindow"),
        }
        assert_eq!(plan.strategy.mode_label(), "timewindow");
    }

    #[test]
    fn plan_carries_cli_flags() {
        let export = minimal_export();
        let plan = build_plan_on(
            None,
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            true,
            true,
            true,
            None,
        )
        .unwrap();
        assert!(plan.validate);
        assert!(plan.reconcile);
        assert!(plan.resume);
    }

    #[test]
    fn expand_destination_templates_substitutes_all_placeholders() {
        let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
        let dest = DestinationConfig {
            destination_type: DestinationType::Local,
            prefix: Some("exports/{date}/{export}/".into()),
            path: Some("/data/{table}/{date}".into()),
            ..Default::default()
        };
        let expanded = expand_destination_templates(dest, "orders");
        assert_eq!(
            expanded.path.as_deref(),
            Some(format!("/data/orders/{today}").as_str())
        );
        assert_eq!(
            expanded.prefix.as_deref(),
            Some(format!("exports/{today}/orders/").as_str())
        );
    }

    fn chunked_export() -> ExportConfig {
        let mut e = minimal_export();
        e.mode = ExportMode::Chunked;
        e.chunk_column = Some("id".into());
        e
    }

    #[test]
    fn a_mysql_keyset_key_with_a_uuid_override_is_refused() {
        use crate::config::SourceType;
        let i = intro(None, &["id"], 1_000_000, Some(100), &[]);
        let mut e = chunked_export();
        e.chunk_column = None;
        e.chunk_by_key = Some("id".into());
        e.columns.insert("ID".into(), "uuid".into());
        let err =
            chunked_strategy_from_introspection(SourceType::Mysql, &e, "t", 3, &i).unwrap_err();
        assert!(
            crate::error::error_code(&err) == Some("RIVET_CONFIG_KEYSET_KEY_UUID_OVERRIDE"),
            "{err}"
        );
        e.chunk_by_key = None;
        assert!(
            chunked_strategy_from_introspection(SourceType::Mysql, &e, "t", 3, &i).is_err(),
            "the auto-selected keyset key is refused too"
        );
        e.chunk_by_key = Some("id".into());
        assert!(
            matches!(
                chunked_strategy_from_introspection(SourceType::Postgres, &e, "t", 3, &i),
                Ok((ExtractionStrategy::Keyset(_), None))
            ),
            "PostgreSQL casts the literal to uuid, so its keyset stays"
        );
        let mut refused = intro(None, &[], 1_000_000, Some(100), &[]);
        refused.refused_keyset_keys = vec![("id".into(), "holds bytes")];
        for key in [Some("id".into()), None] {
            e.chunk_by_key = key;
            let err = chunked_strategy_from_introspection(SourceType::Mysql, &e, "t", 3, &refused)
                .unwrap_err();
            let code = crate::error::error_code(&err);
            assert_eq!(code, Some("RIVET_CONFIG_KEYSET_KEY_UUID_OVERRIDE"), "{err}");
        }
    }

    fn intro(
        single_int_pk: Option<&str>,
        keyset_keys: &[&str],
        row_estimate: i64,
        avg_row_bytes: Option<i64>,
        int_columns: &[&str],
    ) -> crate::source::TableIntrospection {
        crate::source::TableIntrospection {
            single_int_pk: single_int_pk.map(str::to_string),
            keyset_keys: keyset_keys.iter().map(|s| s.to_string()).collect(),
            row_estimate,
            avg_row_bytes,
            int_columns: int_columns.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn chunked_strategy_decision_gates() {
        use crate::config::SourceType;
        let resolve =
            |source_type, export: &ExportConfig, i: &crate::source::TableIntrospection| {
                chunked_strategy_from_introspection(source_type, export, "public.t", 3, i)
                    .map(|(strategy, _)| strategy)
            };
        let base = || {
            let mut e = chunked_export();
            e.chunk_column = None;
            e
        };

        let e = base();
        let i = intro(
            Some("id"),
            &["id"],
            i64::try_from(e.chunk_size).unwrap(),
            Some(100),
            &["id"],
        );
        assert!(matches!(
            resolve(SourceType::Postgres, &e, &i).unwrap(),
            ExtractionStrategy::Snapshot
        ));
        let mut e = base();
        e.chunk_checkpoint = true;
        assert!(
            !matches!(
                resolve(SourceType::Postgres, &e, &i).unwrap(),
                ExtractionStrategy::Snapshot
            ),
            "chunk_checkpoint asks for resumability a snapshot cannot provide"
        );

        let mut e = base();
        e.chunk_by_key = Some("uid".into());
        let i = intro(None, &["uid"], 1_000_000, Some(100), &[]);
        match resolve(SourceType::Postgres, &e, &i).unwrap() {
            ExtractionStrategy::Keyset(k) => assert_eq!(k.key_column, "uid"),
            other @ (ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::TimeWindow { .. }) => {
                panic!("usable chunk_by_key must keyset, got {other:?}")
            }
        }
        let mut e = base();
        e.chunk_by_key = Some("nope".into());
        let err =
            resolve(SourceType::Postgres, &e, &i).expect_err("unusable chunk_by_key must refuse");
        assert!(err.to_string().contains("not a usable keyset key"));
        crate::error::assert_coded(&err, "RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1);

        let mut e = base();
        e.chunk_size_memory_mb = Some(100);
        let i = intro(Some("id"), &["id"], 10_000_000, Some(1024), &["id"]);
        match resolve(SourceType::Postgres, &e, &i).unwrap() {
            ExtractionStrategy::Chunked(p) => assert_eq!(p.chunk_size, 102_400),
            other @ (ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. }) => {
                panic!("expected chunked, got {other:?}")
            }
        }
        let i = intro(Some("id"), &["id"], 10_000_000, Some(0), &["id"]);
        match resolve(SourceType::Postgres, &e, &i).unwrap() {
            ExtractionStrategy::Chunked(p) => assert_eq!(p.chunk_size, 204_800),
            other @ (ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. }) => {
                panic!("expected chunked, got {other:?}")
            }
        }

        let e = base();
        let i = intro(None, &["uuid_col"], 1_000_000, Some(100), &[]);
        match resolve(SourceType::Mysql, &e, &i).unwrap() {
            ExtractionStrategy::Keyset(k) => assert_eq!(k.key_column, "uuid_col"),
            other @ (ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::TimeWindow { .. }) => {
                panic!("mysql auto-keyset expected, got {other:?}")
            }
        }
        let err =
            resolve(SourceType::Postgres, &e, &i).expect_err("PG must not auto-keyset (ADR-0020)");
        assert!(err.to_string().contains("no safe shape"));
        crate::error::assert_coded(&err, "RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1);
    }

    /// A composite chunk_by_key keysets only on the primary key in order, each column of a tuple-cursor type.
    #[test]
    fn a_composite_chunk_by_key_keysets_only_on_the_primary_key_in_order() {
        use crate::config::{ChunkKey, SourceType};
        let key = |cols: &[&str]| ChunkKey::new(cols.iter().map(|c| c.to_string()).collect());
        let table = |pk: &[&str], readable: &[&str]| crate::source::TableIntrospection {
            row_estimate: 1_000_000,
            avg_row_bytes: Some(100),
            primary_key: pk.iter().map(|c| c.to_string()).collect(),
            tuple_cursor_columns: readable.iter().map(|c| c.to_string()).collect(),
            ..Default::default()
        };
        let mut e = chunked_export();
        e.chunk_column = None;
        e.chunk_by_key = key(&["id", "kind"]);
        let usable = table(&["id", "kind"], &["id", "kind"]);
        match chunked_strategy_from_introspection(SourceType::Postgres, &e, "public.t", 3, &usable)
            .unwrap()
            .0
        {
            ExtractionStrategy::Keyset(k) => {
                assert_eq!(k.key_column, "id");
                assert_eq!(k.key_rest, vec!["kind".to_string()]);
                assert_eq!(k.cursor_identity(), "tuple(id,kind)");
            }
            other @ (ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::TimeWindow { .. }) => {
                panic!("composite primary key must keyset, got {other:?}")
            }
        }
        for (cols, i) in [
            (&["kind", "id"][..], table(&["id", "kind"], &["id", "kind"])),
            (
                &["id", "kind"][..],
                table(&["id", "kind", "n"], &["id", "kind", "n"]),
            ),
            (&["id", "kind"][..], table(&[], &["id", "kind"])),
            (&["id", "kind"][..], table(&["id", "kind"], &["id"])),
        ] {
            e.chunk_by_key = key(cols);
            let err =
                chunked_strategy_from_introspection(SourceType::Postgres, &e, "public.t", 3, &i)
                    .expect_err("a composite key that is not the readable primary key must refuse");
            assert!(err.to_string().contains("composite keyset key"), "{err}");
            crate::error::assert_coded(&err, "RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1);
        }
    }

    /// A composite chunk_by_key refuses keyset_incremental before any probe and plans parallel workers.
    #[test]
    fn a_composite_chunk_by_key_refuses_keyset_incremental_but_not_parallel() {
        for (parallel, incremental) in [(1, true), (4, true)] {
            let mut export = minimal_export();
            export.mode = ExportMode::Chunked;
            export.chunk_by_key = crate::config::ChunkKey::new(vec!["id".into(), "kind".into()]);
            export.parallel = parallel;
            export.keyset_incremental = incremental;
            let err = build_plan(
                &no_sessions(),
                &minimal_config(),
                &export,
                Path::new("."),
                None,
            )
            .unwrap_err();
            assert!(format!("{err:#}").contains("mutually exclusive"), "{err:#}");
            crate::error::assert_coded(&err, "RIVET_CONFIG_VALUE_OUT_OF_RANGE", 1);
        }
        for (key, parallel, incremental) in [
            (vec!["id".to_string(), "kind".to_string()], 1, false),
            (vec!["id".to_string(), "kind".to_string()], 4, false),
            (vec!["id".to_string()], 4, false),
            (vec!["id".to_string()], 1, true),
        ] {
            let mut export = minimal_export();
            export.mode = ExportMode::Chunked;
            export.chunk_by_key = crate::config::ChunkKey::new(key);
            export.parallel = parallel;
            export.keyset_incremental = incremental;
            let refused = build_plan(
                &no_sessions(),
                &minimal_config(),
                &export,
                Path::new("."),
                None,
            )
            .err()
            .map(|e| format!("{e:#}"));
            assert!(
                !refused
                    .as_deref()
                    .unwrap_or("")
                    .contains("on a composite key"),
                "{refused:?}"
            );
        }
    }

    #[test]
    fn a_small_table_single_pass_stands_for_the_mode_the_table_would_page_in() {
        use crate::config::SourceType;
        let planned =
            |source_type, export: &ExportConfig, i: &crate::source::TableIntrospection| {
                chunked_strategy_from_introspection(source_type, export, "public.t", 3, i).unwrap()
            };
        let small = |pk: Option<&str>, unique: &[&str]| intro(pk, unique, 3, Some(100), &["id"]);
        let column = chunked_export();
        let mut auto = chunked_export();
        auto.chunk_column = None;
        for (source_type, export, table, stands_for) in [
            (
                SourceType::Postgres,
                &column,
                small(None, &[]),
                Some(PagedMode::Chunked),
            ),
            (
                SourceType::Mysql,
                &auto,
                small(Some("id"), &["uid"]),
                Some(PagedMode::Chunked),
            ),
            (
                SourceType::Mysql,
                &auto,
                small(None, &["uid"]),
                Some(PagedMode::Keyset),
            ),
        ] {
            let (strategy, got) = planned(source_type, export, &table);
            assert!(
                matches!(strategy, ExtractionStrategy::Snapshot),
                "{strategy:?}"
            );
            assert_eq!(got, stands_for, "{source_type:?}");
        }
        let keyless = small(None, &["uid"]);
        assert!(
            chunked_strategy_from_introspection(
                SourceType::Postgres,
                &auto,
                "public.t",
                3,
                &keyless
            )
            .is_err(),
            "a table PostgreSQL cannot page is refused, not read as one pass"
        );

        let large = intro(Some("id"), &["id"], 1_000_000, Some(100), &["id"]);
        assert!(matches!(
            planned(SourceType::Postgres, &column, &large),
            (ExtractionStrategy::Chunked(_), None)
        ));
        let large_keyed = intro(None, &["uid"], 1_000_000, Some(100), &[]);
        assert!(matches!(
            planned(SourceType::Mysql, &auto, &large_keyed),
            (ExtractionStrategy::Keyset(_), None)
        ));
    }

    /// What a run of `plan` is told beside the unfinished range-chunk run `run_c` of its export.
    fn refused_beside_a_chunk_run(plan: &ResolvedRunPlan) -> String {
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let opened_by =
            crate::state::ProgressKey::chunked(&plan.export_name, &plan.source.state_key());
        state
            .chunk_runs()
            .open_chunk_run(&opened_by, "run_c", "h", 3, &[(1, 10)])
            .unwrap();
        let refused = state
            .progress()
            .claim(plan.progress_key())
            .err()
            .expect("refused");
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH")
        );
        refused.to_string()
    }

    #[test]
    fn a_single_pass_of_a_chunked_export_is_refused_as_a_chunked_run_without_its_checkpoint() {
        let full = build_plan(
            &no_sessions(),
            &minimal_config(),
            &minimal_export(),
            Path::new("."),
            None,
        )
        .unwrap();
        assert_eq!(full.strategy.mode_label(), "full");
        let said = refused_beside_a_chunk_run(&full);
        for want in [
            "this export now runs as `full`",
            "restore the `chunked` settings",
        ] {
            assert!(said.contains(want), "`mode: full`: {want} in {said}");
        }

        let mut single_pass = full.clone();
        single_pass.single_pass_of = Some(PagedMode::Chunked);
        assert_eq!(single_pass.strategy.mode_label(), "full");
        let said = refused_beside_a_chunk_run(&single_pass);
        let abandon = format!(
            "`rivet state reset-chunks -c <config> --export {}` abandons it",
            full.export_name
        );
        for want in [
            "run run_c of mode `chunked` is unfinished",
            "runs without the checkpoint that run was opened with",
            "restore the checkpoint setting (`chunk_checkpoint: true`)",
            abandon.as_str(),
        ] {
            assert!(said.contains(want), "{want} in {said}");
        }

        single_pass.single_pass_of = Some(PagedMode::Keyset);
        let said = refused_beside_a_chunk_run(&single_pass);
        assert!(said.contains("this export now runs as `keyset`"), "{said}");
    }

    /// The escape is for a table with a real estimate and no explicit chunk knob.
    #[test]
    fn the_small_table_escape_leaves_an_unknown_estimate_and_explicit_knobs_chunked() {
        use crate::config::SourceType;
        let stays_chunked = |export: &ExportConfig, rows: i64| {
            let i = intro(Some("id"), &["id"], rows, Some(100), &["id"]);
            matches!(
                chunked_strategy_from_introspection(
                    SourceType::Postgres,
                    export,
                    "public.t",
                    3,
                    &i
                ),
                Ok((ExtractionStrategy::Chunked(_), None))
            )
        };
        let plain = chunked_export();
        assert!(!stays_chunked(&plain, 3), "three rows are one pass");
        assert!(stays_chunked(&plain, 0), "no estimate is not a small table");
        let mut count = chunked_export();
        count.chunk_count = Some(2);
        assert!(stays_chunked(&count, 3), "chunk_count");
        let mut days = chunked_export();
        days.chunk_by_days = Some(1);
        assert!(stays_chunked(&days, 3), "chunk_by_days");
        let mut checkpoint = chunked_export();
        checkpoint.chunk_checkpoint = true;
        assert!(stays_chunked(&checkpoint, 3), "chunk_checkpoint");
    }

    /// What a chunked export of a table the catalog estimates at `estimate` rows (and holds `rows`) plans, and the bounded counts it ran.
    fn plan_after_confirm(
        source_type: crate::config::SourceType,
        export: &ExportConfig,
        estimate: i64,
        rows: i64,
    ) -> (ExtractionStrategy, Vec<String>) {
        let mut catalog = KeyedCatalog::of(crate::types::RivetType::Int64, estimate);
        catalog.rows = rows;
        catalog.single_int_pk = Some("id".into());
        let mut catalog = catalog.build();
        let introspection = introspect_table(
            &mut catalog,
            source_type,
            crate::sql::TableName::written("t"),
            export,
        )
        .expect("the catalog probe answers");
        let (strategy, _) =
            chunked_strategy_from_introspection(source_type, export, "t", 3, &introspection)
                .expect("a chunked shape plans");
        (strategy, catalog.seen_sql)
    }

    /// A catalog estimate that fits one chunk downgrades `mode: chunked` to one pass only when a read bounded by the chunk agrees, on every engine.
    #[test]
    fn a_stale_low_estimate_does_not_downgrade_chunked_to_one_pass() {
        use crate::config::SourceType::{Mssql, Mysql, Oracle, Postgres};
        let sized = |chunk_size: usize| {
            let mut e = chunked_export();
            e.chunk_column = None;
            e.chunk_size = chunk_size;
            e
        };
        for engine in [Mysql, Postgres, Mssql, Oracle] {
            let (strategy, counts) = plan_after_confirm(engine, &sized(5), 5, 40);
            assert!(
                matches!(strategy, ExtractionStrategy::Chunked(_)),
                "{engine:?}"
            );
            assert_eq!(counts.len(), 1, "{engine:?}: one bounded count: {counts:?}");
            assert!(
                counts[0].contains('6'),
                "{engine:?}: the cap is chunk_size + 1: {counts:?}"
            );

            for (estimate, rows) in [(5, 5), (5, 0), (3, 4)] {
                let (strategy, counts) = plan_after_confirm(engine, &sized(5), estimate, rows);
                assert!(
                    matches!(strategy, ExtractionStrategy::Snapshot),
                    "{engine:?}: estimate {estimate} over {rows} rows is one pass"
                );
                assert_eq!(counts.len(), 1, "{engine:?}");
            }

            for (estimate, rows) in [(0, 40), (6, 40), (6, 3), (-1, 40)] {
                let (strategy, counts) = plan_after_confirm(engine, &sized(5), estimate, rows);
                assert!(
                    matches!(strategy, ExtractionStrategy::Chunked(_)),
                    "{engine:?}: estimate {estimate} stays chunked"
                );
                assert!(
                    counts.is_empty(),
                    "{engine:?}: no read for estimate {estimate}: {counts:?}"
                );
            }
        }
    }

    /// An explicit chunk knob, a keyset key or a memory-sized chunk keeps the plan it had, and reads no more than its own ceiling.
    #[test]
    fn the_bounded_confirmation_leaves_explicit_knobs_and_keyset_keys_alone() {
        use crate::config::SourceType::Mysql;
        let by_pk = || {
            let mut e = chunked_export();
            e.chunk_column = None;
            e
        };
        let mut count = by_pk();
        count.chunk_count = Some(2);
        let mut days = by_pk();
        days.chunk_by_days = Some(1);
        let mut checkpoint = by_pk();
        checkpoint.chunk_checkpoint = true;
        for export in [&count, &days, &checkpoint] {
            let (strategy, counts) = plan_after_confirm(Mysql, export, 3, 40);
            assert!(matches!(strategy, ExtractionStrategy::Chunked(_)));
            assert!(counts.is_empty(), "{counts:?}");
        }
        let mut keyset = by_pk();
        keyset.chunk_by_key = Some("k".into());
        keyset.chunk_size = 5;
        let (strategy, counts) = plan_after_confirm(Mysql, &keyset, 3, 40);
        assert!(matches!(strategy, ExtractionStrategy::Keyset(_)));
        assert!(counts.is_empty(), "{counts:?}");

        let mut memory = by_pk();
        memory.chunk_size_memory_mb = Some(1);
        let (strategy, counts) = plan_after_confirm(Mysql, &memory, 3, 40);
        assert!(matches!(strategy, ExtractionStrategy::Snapshot));
        assert!(
            counts.len() == 1 && counts[0].contains("5000001"),
            "the read is bounded by the memory ceiling: {counts:?}"
        );
    }

    /// A shape refused on a large table is refused on one that fits in a chunk, and a shape that plans is still one pass there.
    #[test]
    fn a_chunked_shape_is_validated_whatever_the_row_estimate() {
        use crate::config::SourceType;
        let resolve =
            |source_type, export: &ExportConfig, i: &crate::source::TableIntrospection| {
                chunked_strategy_from_introspection(source_type, export, "public.t", 3, i)
            };
        let stands_for = |plan: Result<(ExtractionStrategy, Option<PagedMode>)>| match plan {
            Ok((ExtractionStrategy::Snapshot, mode)) => mode,
            other => panic!("one pass expected, got {other:?}"),
        };
        for rows in [3, 1_000_000] {
            let mut decimal = chunked_export();
            decimal.chunk_column = Some("amount".into());
            let i = intro(Some("id"), &["id"], rows, Some(100), &["id"]);
            let err = resolve(SourceType::Postgres, &decimal, &i).unwrap_err();
            assert!(
                err.to_string().contains("is not an integer-family column"),
                "{rows} rows: {err}"
            );

            let mut keyless = chunked_export();
            keyless.chunk_column = None;
            let i = intro(None, &[], rows, Some(100), &[]);
            for engine in [SourceType::Postgres, SourceType::Mysql] {
                let err = resolve(engine, &keyless, &i).unwrap_err();
                assert!(
                    err.to_string().contains("found no safe shape"),
                    "{rows} rows: {err}"
                );
            }

            let mut uuid = keyless.clone();
            uuid.columns.insert("uid".into(), "uuid".into());
            let i = intro(None, &["uid"], rows, Some(100), &[]);
            let err = resolve(SourceType::Mysql, &uuid, &i).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_CONFIG_KEYSET_KEY_UUID_OVERRIDE"),
                "{rows} rows"
            );
        }
        let mut auto = chunked_export();
        auto.chunk_column = None;
        let small = intro(None, &["uid"], 3, Some(100), &[]);
        assert_eq!(
            stands_for(resolve(SourceType::Mysql, &auto, &small)),
            Some(PagedMode::Keyset)
        );
        let mut explicit = chunked_export();
        explicit.chunk_column = Some("id".into());
        let small = intro(Some("id"), &["id"], 3, Some(100), &["id"]);
        assert_eq!(
            stands_for(resolve(SourceType::Postgres, &explicit, &small)),
            Some(PagedMode::Chunked)
        );
    }

    #[test]
    fn keyset_checkpoint_and_incremental_are_independent_plan_flags() {
        use crate::config::SourceType;
        let resolve = |export: &ExportConfig, i: &crate::source::TableIntrospection| {
            chunked_strategy_from_introspection(SourceType::Postgres, export, "public.t", 3, i)
                .map(|(strategy, _)| strategy)
        };
        let i = intro(Some("id"), &["uid"], 1_000_000, Some(100), &["id"]);

        let mut e = chunked_export();
        e.chunk_column = None;
        e.chunk_by_key = Some("uid".into());
        e.chunk_checkpoint = true;
        e.keyset_incremental = false;
        match resolve(&e, &i).unwrap() {
            ExtractionStrategy::Keyset(k) => {
                assert!(k.checkpoint, "chunk_checkpoint must set checkpoint");
                assert!(
                    !k.incremental,
                    "chunk_checkpoint alone must NOT imply incremental (the safety fix)"
                );
            }
            other @ (ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::TimeWindow { .. }) => {
                panic!("expected keyset, got {other:?}")
            }
        }

        e.keyset_incremental = true;
        match resolve(&e, &i).unwrap() {
            ExtractionStrategy::Keyset(k) => {
                assert!(k.checkpoint && k.incremental, "opt-in must set both");
            }
            other @ (ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::TimeWindow { .. }) => {
                panic!("expected keyset, got {other:?}")
            }
        }

        e.chunk_checkpoint = false;
        e.keyset_incremental = true;
        match resolve(&e, &i).unwrap() {
            ExtractionStrategy::Keyset(k) => {
                assert!(
                    k.checkpoint && k.incremental,
                    "keyset_incremental must imply checkpoint (else it is a silent no-op): {k:?}"
                );
            }
            other @ (ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::TimeWindow { .. }) => {
                panic!("expected keyset, got {other:?}")
            }
        }
    }

    #[test]
    fn chunk_count_zero_is_rejected() {
        let mut export = chunked_export();
        export.chunk_count = Some(0);
        let err = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("chunk_count") && err.to_string().contains('1'),
            "expected 'chunk_count must be >= 1', got: {err}"
        );
    }

    #[test]
    fn chunk_count_with_chunk_by_days_is_rejected() {
        let mut export = chunked_export();
        export.chunk_count = Some(10);
        export.chunk_by_days = Some(7);
        let err = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("mutually exclusive"),
            "expected 'mutually exclusive', got: {err}"
        );
    }

    #[test]
    fn chunk_count_valid_threads_through_to_plan() {
        let mut export = chunked_export();
        export.chunk_count = Some(5);
        let plan = build_plan(
            &no_sessions(),
            &minimal_config(),
            &export,
            Path::new("."),
            None,
        )
        .unwrap();
        match &plan.strategy {
            ExtractionStrategy::Chunked(cp) => assert_eq!(cp.chunk_count, Some(5)),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => panic!("expected Chunked"),
        }
    }

    #[test]
    fn heavy_chunk_warning_fires_only_on_a_wide_fixed_size_chunk() {
        assert!(heavy_chunk_warning("t", 100_000, Some(512), false).is_none());
        let w = heavy_chunk_warning("t", 100_000, Some(8192), false)
            .expect("a wide fixed-size chunk must warn");
        assert!(w.contains("chunk_size_memory_mb"), "must name the fix: {w}");
        assert!(
            w.contains("ERROR 3024"),
            "must name the field failure mode: {w}"
        );
        assert!(heavy_chunk_warning("t", 100_000, Some(8192), true).is_none());
        assert!(heavy_chunk_warning("t", 100_000, None, false).is_none());
        assert!(heavy_chunk_warning("t", 100_000, Some(0), false).is_none());
        assert!(heavy_chunk_warning("t", 2_000_000, Some(300), false).is_some());
    }

    #[test]
    fn full_strategy_mongo_parallel_without_page_size_is_snapshot_and_warns() {
        let base = "source: { type: mongo, url: \"mongodb://127.0.0.1:27017/db\"MONGO }\n\
                    exports:\n  - name: m\n    table: coll\n    mode: full\n    parallel: 4\n    \
                    format: parquet\n    destination: { type: local, path: ./o }\n";
        let cfg_no_page =
            crate::config::Config::from_yaml(&base.replace("MONGO", "")).expect("parses");
        assert!(
            matches!(
                full_strategy(&cfg_no_page, &cfg_no_page.exports[0]),
                ExtractionStrategy::Snapshot
            ),
            "mongo full + parallel WITHOUT page_size must be Snapshot (parallel is a no-op)"
        );
        let cfg_page =
            crate::config::Config::from_yaml(&base.replace("MONGO", ", mongo: { page_size: 500 }"))
                .expect("parses");
        assert!(
            matches!(
                full_strategy(&cfg_page, &cfg_page.exports[0]),
                ExtractionStrategy::Keyset(_)
            ),
            "mongo full + parallel WITH page_size must engage the _id-range Keyset runner"
        );
    }

    /// A `source.mongo:` block on a SQL source pages nothing: the export stays one snapshot.
    #[test]
    fn a_mongo_block_on_a_sql_source_does_not_page_a_full_export() {
        let yaml = "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:5432/db\", \
                    mongo: { page_size: 500 } }\nexports:\n  - name: e\n    table: t\n    mode: full\n    \
                    format: parquet\n    destination: { type: local, path: ./o }\n";
        let cfg = crate::config::Config::from_yaml(yaml).expect("parses");
        assert!(
            matches!(
                full_strategy(&cfg, &cfg.exports[0]),
                ExtractionStrategy::Snapshot
            ),
            "{:?}",
            full_strategy(&cfg, &cfg.exports[0])
        );
    }

    #[test]
    fn full_strategy_warns_only_for_a_mongo_full_export_with_parallel_above_one_and_no_page_size() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let warned = |name: &str, source: &str, parallel: u32| {
            let yaml = format!(
                "source: {source}\nexports:\n  - name: {name}\n    table: coll\n    mode: full\n    \
                 parallel: {parallel}\n    format: parquet\n    destination: {{ type: local, path: ./o }}\n"
            );
            let cfg = crate::config::Config::from_yaml(&yaml).expect("parses");
            full_strategy(&cfg, &cfg.exports[0]);
            captured_warnings_mentioning(&format!("export '{name}'"))
        };
        let mongo = "{ type: mongo, url: \"mongodb://127.0.0.1:27017/db\" }";
        let postgres = "{ type: postgres, url: \"postgresql://u:p@127.0.0.1:5432/db\" }";
        let said = warned("fs_mongo_par4", mongo, 4);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("page_size"), "{said:?}");
        assert_eq!(warned("fs_mongo_par2", mongo, 2).len(), 1);
        assert!(warned("fs_mongo_par1", mongo, 1).is_empty());
        assert!(warned("fs_pg_par4", postgres, 4).is_empty());
    }

    #[test]
    fn expand_destination_templates_no_placeholders_unchanged() {
        let dest = DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some("./out".into()),
            ..Default::default()
        };
        let expanded = expand_destination_templates(dest, "orders");
        assert_eq!(expanded.path.as_deref(), Some("./out"));
        assert!(expanded.prefix.is_none());
    }

    #[test]
    fn expand_destination_templates_is_idempotent_on_already_expanded_strings() {
        let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
        let once = expand_destination_templates(
            DestinationConfig {
                destination_type: DestinationType::Local,
                prefix: Some("runs/{date}/{export}/".into()),
                ..Default::default()
            },
            "orders",
        );
        let twice = expand_destination_templates(once.clone(), "orders");
        assert_eq!(once.prefix, twice.prefix);
        assert_eq!(
            once.prefix.as_deref(),
            Some(format!("runs/{today}/orders/").as_str())
        );
    }

    /// The description `check` and `plan` give is of what the planner resolved, never of the config alone.
    #[test]
    fn an_export_as_planned_carries_the_planners_resolutions() {
        let mut chunked = crate::config::sample_export("e");
        chunked.mode = ExportMode::Chunked;
        chunked.chunk_size = 100_000;
        chunked.chunk_column = None;

        let range = chunked_plan(&chunked, "id".into(), 250, 3);
        let planned = export_as_planned(&chunked, &range);
        assert_eq!(planned.mode, ExportMode::Chunked);
        assert_eq!(planned.chunk_column.as_deref(), Some("id"));
        assert_eq!(planned.chunk_size, 250);

        let mut ranged = chunked.clone();
        ranged.chunk_column = Some("stale".into());
        let keyset = ExtractionStrategy::Keyset(KeysetPlan {
            key_column: "ref".into(),
            chunk_size: 700,
            checkpoint: false,
            incremental: false,
            parallel: 1,
            key_rest: Vec::new(),
        });
        let planned = export_as_planned(&ranged, &keyset);
        assert_eq!(planned.chunk_key_lead(), Some("ref"));
        assert_eq!(planned.chunk_column, None);
        assert_eq!(planned.chunk_size, 700);

        let planned = export_as_planned(&ranged, &ExtractionStrategy::Snapshot);
        assert_eq!(planned.mode, ExportMode::Full);
        assert_eq!(planned.chunk_column, None);

        let mut full = ranged.clone();
        full.mode = ExportMode::Full;
        let planned = export_as_planned(&full, &range);
        assert_eq!(planned.mode, ExportMode::Full);
        assert_eq!(planned.chunk_column.as_deref(), Some("stale"));
        assert_eq!(planned.chunk_size, 100_000);
    }

    /// Past the fast path the introspection probe needs the URL.
    #[test]
    fn the_rebuilt_probe_url_error_keeps_the_resolve_url_code() {
        let mut config = minimal_config();
        config.source.url = None;
        config.source.url_env = Some("RIVET_TEST_UNSET_SOURCE_URL_VAR".into());
        let mut export = minimal_export();
        export.mode = ExportMode::Chunked;
        export.chunk_column = Some("id".into());
        export.chunk_size_memory_mb = Some(256);
        export.table = Some("orders".into());
        let err = build_plan(&no_sessions(), &config, &export, Path::new("."), None).unwrap_err();
        assert!(
            format!("{err}")
                .contains("chunked mode needs the source URL for the introspection probe"),
            "{err:#}"
        );
        crate::error::assert_coded(&err, "RIVET_CONFIG_SECRET_UNSET", 1);
    }

    /// Under `columns_from: grants` a table export is projected onto the readable columns the probe names.
    #[test]
    fn a_table_export_is_projected_onto_the_readable_columns() {
        use crate::plan::test_support::describing;
        let mut source = minimal_source_config();
        source.columns_from = Some(crate::config::ColumnsFrom::Grants);
        let mut export = minimal_export();
        export.table = Some("orders".into());
        export.cursor_column = Some("id".into());
        let mut probe = describing(crate::types::RivetType::Int64, None);
        probe.catalog = std::mem::take(&mut probe.catalog).readable(
            "orders",
            crate::source::cdc::ReadableColumns {
                columns: vec!["id".into(), "name".into()],
                select: crate::sql::Statement::in_test("SELECT `id`, `name` FROM `orders`"),
                unreadable: Vec::new(),
            },
        );
        let got = project_table_read(Some(&mut probe), &no_sessions(), &source, &export)
            .unwrap()
            .expect("a table export under grants is projected");
        assert_eq!(
            got.table_select.as_deref(),
            Some("SELECT `id`, `name` FROM `orders`")
        );
        export.cursor_column = Some("secret".into());
        let err =
            project_table_read(Some(&mut probe), &no_sessions(), &source, &export).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_COLUMNS_UNREADABLE", 1);
    }

    /// Without `columns_from: grants` a table export is read as written.
    #[test]
    fn a_table_export_without_grants_is_not_projected() {
        use crate::plan::test_support::describing;
        let mut export = minimal_export();
        export.table = Some("orders".into());
        let mut probe = describing(crate::types::RivetType::Int64, None);
        let got = project_table_read(
            Some(&mut probe),
            &no_sessions(),
            &minimal_source_config(),
            &export,
        )
        .unwrap();
        assert!(got.is_none());
    }
}
