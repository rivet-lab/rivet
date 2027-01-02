//! The decisions `run` takes before its first write, taken by `check`, `doctor` and `plan` through the same functions.

use crate::pipeline::cdc;
use crate::pipeline::cdc_admission::{AdmittedStream, Asker, Stream};
use crate::pipeline::cdc_job;
use crate::pipeline::chunked;
use crate::pipeline::load_spec;
use crate::pipeline::stored_progress;
use crate::pipeline::summary::RunSummary;
use crate::pipeline::unit_driver;
use crate::pipeline::{changed_columns, schema_drift};
use std::collections::BTreeMap;
use std::path::Path;

use crate::config::{Config, ExportConfig, ExportMode};
use crate::error::Result;
use crate::pipeline::sessions::RunSessions;
use crate::plan::ResolvedRunPlan;
use crate::plan::validate::Diagnostic;
use crate::source::Source;
use crate::state::{CommandState, StateStore};

use crate::pipeline::job::execute::unexpanded_partition_error;
use crate::pipeline::job::open_columns_check::plan_open_columns;
use crate::pipeline::job::plan_warnings::log_plan_diagnostics;
use crate::pipeline::job::settle::{time_columns_are_comparable, unsettled_cursor_warning};
use crate::pipeline::run_set::RunSet;

/// The run-only switches that change what a plan decides.
#[derive(Clone, Copy, Default)]
pub struct PlanFlags {
    pub validate: bool,
    pub reconcile: bool,
    pub resume: bool,
    pub strict: bool,
}

impl PlanFlags {
    /// The flags of a `run`: its validate, reconcile, resume and strict switches.
    pub(crate) fn of_run(opts: &crate::pipeline::RunOptions<'_>) -> Self {
        Self {
            validate: opts.validate,
            reconcile: opts.reconcile,
            resume: opts.resume,
            strict: opts.strict,
        }
    }
}

/// One batch export as run would plan it: its plan and the non-refusing diagnostics.
pub struct PlannedExport {
    pub plan: ResolvedRunPlan,
    pub diags: Vec<Diagnostic>,
}

/// One batch export that `run` would plan and go on to execute; only [`plan_and_admit`] makes one.
pub struct AdmittedExport {
    pub planned: PlannedExport,
    rehearsed: stored_progress::Rehearsed,
}

/// The batch plan of one export, with a missing relation coded and a rejected plan refused: the one build `run` executes.
pub(crate) fn plan_batch_export(
    engines: crate::source::engine_interface::Engines,
    probe: Option<&mut dyn Source>,
    config: &Config,
    export: &ExportConfig,
    config_dir: &Path,
    flags: PlanFlags,
    params: Option<&BTreeMap<String, String>>,
) -> Result<PlannedExport> {
    if flags.validate || flags.reconcile {
        refuse_unvalidatable_export(export)?;
    }
    let plan = crate::plan::build::build_plan_on(
        probe,
        engines.of,
        config,
        export,
        config_dir,
        flags.validate,
        flags.reconcile,
        flags.resume,
        params,
    )
    .map_err(missing_relation_of(export))?;
    let diags = crate::plan::validate_plan(&plan);
    if let Some(err) = log_plan_diagnostics(&plan.export_name, &diags) {
        return Err(err);
    }
    Ok(PlannedExport { plan, diags })
}

/// The refusal `run --validate` / `--reconcile` raises for an export its destination can never validate.
pub(crate) fn refuse_unvalidatable_export(export: &ExportConfig) -> Result<()> {
    crate::pipeline::validate_manifest::refuse_unmeetable_content_verify(
        &export.name,
        export.verify,
        export.destination.destination_type,
        "run without `--validate` / `--reconcile`, or set `verify: size` on the export.",
    )
}

/// The refusals the source's own catalog decides before a write: an override the wire type cannot take, a missing relation, a strict or settle column.
pub(crate) fn admit_columns(
    (src, state): (&mut dyn Source, Option<&StateStore>),
    config: &Config,
    plan: &ResolvedRunPlan,
    export: &ExportConfig,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
    strict: bool,
) -> Result<()> {
    crate::plan::type_probe::refuse_override_wire_mismatch_on(
        src,
        config,
        export,
        &plan.column_overrides,
        config_dir,
        params,
    )?;
    let mut mappings = match crate::plan::type_probe::probe_mappings(
        src,
        crate::plan::type_probe::ReadAs::of(export),
        plan.typed_query(),
        &plan.column_overrides,
    ) {
        Ok(m) => m,
        Err(e) => {
            let e = crate::source::code_a_missing_relation(
                e,
                &export.name,
                export.table.as_deref(),
                export.query.as_deref(),
            );
            return refuse_unless_the_source_was_away(e);
        }
    };
    if let Some(state) = state {
        schema_drift::recall_windowed_probe(src, state, plan, &mut mappings);
    }
    time_columns_are_comparable(plan, Some(&mappings))?;
    if let Some(w) = unsettled_cursor_warning(plan, Some(&mappings)) {
        log::warn!("{w}");
    }
    let names: Vec<String> = mappings.iter().map(|m| m.column_name.clone()).collect();
    let mut open = Some(mappings);
    plan_open_columns(plan, &mut open, strict, None)?;
    if let (Some(state), Some(open)) = (state, &open) {
        schema_drift::refuse_open_drift(state, plan, open, &mut RunSummary::default())?;
        changed_columns::refuse_replaced(plan, state, open)?;
    }
    refuse_unreadable_statement(src, plan, &names)
}

/// `err` of a column probe as the refusal the read itself ends with; one the run would retry is left to the run.
fn refuse_unless_the_source_was_away(err: anyhow::Error) -> Result<()> {
    let away = crate::error::named_code(&err).is_none() && crate::error::retry::is_transient(&err);
    if seeded!("check-skips-the-refused-query", true, away) {
        return Ok(());
    }
    Err(crate::source::code_read_failure(err))
}

/// The refusal the source gives the statement a `time_window` or incremental run of `plan` over `columns` sends, asked without reading a row.
fn refuse_unreadable_statement(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    columns: &[String],
) -> Result<()> {
    if let Some(query) = described_statement(plan)? {
        src.catalog()
            .type_mappings(&query, &crate::types::ColumnOverrides::new())
            .map_err(|e| {
                let e = crate::source::code_read_failure(e);
                unit_driver::refuse_a_cursor_case_miss(e, src, plan)
            })?;
    }
    if seeded!("check-skips-the-read-refusal", false, true) {
        src.catalog()
            .refuse_read(&plan.base_query, plan.strategy.incremental_plan())
            .or_else(refuse_unless_the_source_was_away)?;
    }
    let names: Vec<&str> = columns.iter().map(String::as_str).collect();
    let cursor = plan.strategy.cursor_extract_column();
    cursor
        .filter(|_| seeded!("check-skips-the-cursor-case", false, true))
        .map_or(Ok(()), |c| crate::types::refuse_cursor_case_miss(c, &names))
}

/// The statement of a `time_window` or incremental `plan` in a form the source describes without reading, `None` for a read over the base query itself.
fn described_statement(plan: &ResolvedRunPlan) -> Result<Option<crate::sql::Statement>> {
    let source = plan.source.source_type;
    if let crate::plan::ExtractionStrategy::TimeWindow { .. } = plan.strategy {
        return Ok(plan
            .strategy
            .resolve_query(&plan.base_query, source, plan.window_day.get())
            .filter(|_| seeded!("check-skips-the-time-window", false, true)));
    }
    let cursor = plan
        .strategy
        .incremental_plan()
        .filter(|_| seeded!("check-skips-the-incremental-read", false, true));
    let engine = crate::sql::dialect::SqlEngine::try_from(source).ok();
    let (Some(cursor), Some(engine)) = (cursor, engine) else {
        return Ok(None);
    };
    crate::source::query::incremental_rows_query(&plan.base_query, cursor, engine).map(Some)
}

/// The refusal a chunked run of `plan` meets when it cuts its windows.
fn refuse_uncuttable_chunks(src: &mut dyn Source, plan: &ResolvedRunPlan) -> Result<()> {
    if let crate::plan::ExtractionStrategy::Chunked(cp) = &plan.strategy
        && seeded!("check-skips-the-chunk-windows", false, true)
    {
        chunked::chunk_windows(src, plan, cp)?;
    }
    Ok(())
}

/// The exports `config` runs for `export_name` with every `partition_by` expanded, as `run` selects them.
pub(crate) fn select_exports(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    export_name: Option<&str>,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
) -> Result<Vec<ExportConfig>> {
    RunSet::select(config, export_name)?.in_process(engines, &config.source, config_dir, params)
}

/// The assemblies and the shared source connection (or why it failed) one export is planned and admitted against.
pub struct Probe<'a> {
    pub engines: crate::source::engine_interface::Engines,
    pub warehouses: crate::load::target::Warehouses,
    pub src: &'a mut std::result::Result<Box<dyn Source>, anyhow::Error>,
    /// Whether the windows of a chunked export are cut here; `rivet plan` cuts and seals them itself.
    pub cut_chunks: bool,
}

/// The shared source connection, `None` when it failed.
fn connected(src: &mut Result<Box<dyn Source>>) -> Option<&mut dyn Source> {
    match src {
        Ok(s) => Some(s.as_mut()),
        Err(_) => None,
    }
}

/// [`connected`], with the limits of the last batch export off.
fn without_limits(src: &mut Result<Box<dyn Source>>) -> Result<Option<&mut dyn Source>> {
    let mut shared = connected(src);
    if let Some(src) = &mut shared {
        src.limit_statements(Default::default())?;
    }
    Ok(shared)
}

/// One batch export, or one baseline leg of a CDC export, planned and then admitted against the shared source connection.
pub fn plan_and_admit(
    Probe {
        engines,
        warehouses,
        src,
        cut_chunks,
    }: Probe<'_>,
    state: Option<&StateStore>,
    config: &Config,
    export: &ExportConfig,
    config_path: &str,
    flags: PlanFlags,
    params: Option<&BTreeMap<String, String>>,
) -> Result<AdmittedExport> {
    let config_dir = crate::pipeline::cdc_job::dir_of(config_path);
    plan_batch_export(
        engines,
        connected(src),
        config,
        export,
        config_dir,
        flags,
        params,
    )
    .and_then(|p| {
        if export.partition_by.is_none() && seeded!("check-skips-the-partition-token", false, true) {
            refuse_to_seal(&p.plan)?;
        }
        let src = connected(src);
        stored_progress::Rehearsed::of(state, config, &p.plan, src, config_path).map(|r| AdmittedExport {
            planned: p,
            rehearsed: r,
        })
    })
    .and_then(|p| refuse_recorded_unit(crate::pipeline::Assembly { engines, warehouses }, state, config, export, config_dir, params).map(|()| p))
    .and_then(|p| match src.as_deref_mut() {
        Ok(s) => {
            let plan = p.rehearsed.bound(&p.planned.plan);
            admit_columns((s, state), config, plan, export, config_dir, params, flags.strict)?;
            crate::pipeline::keyset::boundaries::refuse_an_unreadable_ceiling(s, state, &p.planned.plan)?;
            if cut_chunks {
                refuse_uncuttable_chunks(s, &p.planned.plan)?;
            }
            refuse_a_stream_prefix(&p.planned.plan)?;
            Ok(p)
        }
        Err(_)
            if p.planned.plan.column_overrides.is_empty()
                || seeded!("check-unreachable-override-admitted", true, false) =>
        {
            Ok(p)
        }
        Err(cause) => Err(crate::error::recoded(cause, crate::error::codes::PLAN_SOURCE_UNREADABLE, format!(
                "export '{}' was not admitted: the source could not be reached, so its `columns:` overrides were not checked against the catalog: {cause:#}",
                export.name
            ))),
    })
    .map_err(|e| {
        if seeded!("dropped-table-under-a-cursor-miscoded", true, false) {
            return e;
        }
        let grants = engines.grants_of(&config.source);
        let grants = grants.filter(|_| seeded!("check-skips-the-revoked-column", false, true));
        let e = crate::source::column_grants::code_a_revoked_column(e, &export.name, grants, false);
        missing_relation_of(export)(e)
    })
}

/// The refusal a batch run of `plan` gives a prefix that holds a change stream's manifest.
fn refuse_a_stream_prefix(plan: &ResolvedRunPlan) -> Result<()> {
    if seeded!("check-skips-the-prefix-mode", true, false) {
        return Ok(());
    }
    crate::pipeline::frame::RunnerFrame::rehearse_cross_shape_prefix(&plan.destination, "batch")
}

/// The recorded-unit refusal `run` meets, read from the state beside the config.
fn refuse_recorded_unit(
    assembly: crate::pipeline::Assembly,
    state: Option<&StateStore>,
    config: &Config,
    export: &ExportConfig,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
) -> Result<()> {
    let Some(state) = state else {
        return Ok(());
    };
    let overrides = load_spec::declared_overrides(config, export)?;
    load_spec::refuse_recorded_unit(
        assembly, config, export, state, config_dir, params, &overrides,
    )
}

/// The refusal the change stream gives over its table's columns: a column named like one rivet adds, or a `row_hash` list that names a missing one.
fn refuse_stream_columns(
    src: &mut dyn Source,
    config: &Config,
    export: &ExportConfig,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
) -> Result<()> {
    if seeded!("check-skips-the-stream-columns", true, false) {
        return Ok(());
    }
    let hash = &export.meta_columns.row_hash;
    for (table, query) in crate::plan::type_probe::report_units(export, config_dir, params)? {
        let table = table.as_deref().or(export.table.as_deref()).unwrap_or("");
        let query = if config.source.columns_from_grants() {
            match src
                .catalog()
                .readable_columns(crate::sql::TableName::written(table))
            {
                Ok(Some(readable)) => readable.select,
                _ => continue,
            }
        } else {
            query
        };
        let none = crate::types::ColumnOverrides::new();
        let Ok(columns) = src.catalog().type_mappings(&query, &none) else {
            continue;
        };
        let names: Vec<String> = columns.iter().map(|c| c.column_name.clone()).collect();
        crate::source::cdc::refuse_reserved_columns(table, names.iter().map(String::as_str))?;
        if let Some(key) = crate::config::load::effective_load(config, export, Some(table))
            .and_then(|l| l.pk.declared())
            .filter(|_| seeded!("check-skips-the-stream-key", false, true))
        {
            cdc::refuse_undeclared_key(&export.name, table, &key, &columns)?;
        }
        crate::enrich::stream_hash_columns(&names, hash)?;
        let why = src.types().stopped_delete(&columns);
        if let Some(w) = crate::source::cdc::stopped_delete_warning(&export.name, table, why) {
            log::warn!("{w}");
        }
    }
    Ok(())
}

/// The refusal of a prefix of the CDC `export` that holds files of another mode.
fn rehearse_stream_prefixes(export: &ExportConfig) -> Result<()> {
    if seeded!("check-skips-the-prefix-mode", true, false) {
        return Ok(());
    }
    for (_, destination) in crate::pipeline::cdc_job::table_destinations(export)? {
        crate::pipeline::frame::RunnerFrame::rehearse_cross_shape_prefix(&destination, "cdc")?;
    }
    Ok(())
}

/// Every selected batch export, and with `whole_run` its chunk windows (`rivet plan` cuts them itself) and every selected CDC export's capture prerequisites and pending baseline legs, planned and admitted as `run` would, in run order, stopping before the first write.
pub fn plan_run(
    assembly: crate::pipeline::Assembly,
    config: &Config,
    command: &CommandState,
    export_name: Option<&str>,
    params: Option<&BTreeMap<String, String>>,
    flags: PlanFlags,
    whole_run: bool,
) -> Result<Vec<(String, Result<AdmittedExport>)>> {
    let sessions = RunSessions::of_run(assembly, 0);
    plan_run_over(
        &sessions,
        config,
        command,
        export_name,
        params,
        flags,
        whole_run,
    )
}

/// [`plan_run`] over the connections of `sessions`, which keep the one it asked over.
pub fn plan_run_over(
    sessions: &RunSessions,
    config: &Config,
    command: &CommandState,
    export_name: Option<&str>,
    params: Option<&BTreeMap<String, String>>,
    flags: PlanFlags,
    whole_run: bool,
) -> Result<Vec<(String, Result<AdmittedExport>)>> {
    let config_path = command.config_path();
    let assembly = sessions.assembly();
    let crate::pipeline::Assembly {
        engines,
        warehouses,
    } = assembly;
    let config_dir = cdc_job::dir_of(config_path);
    let exports = select_exports(engines, config, export_name, config_dir, params)?;
    let state = seeded!(
        "setup-green-over-dead-state-postgres",
        command.store_if_present().ok().flatten(),
        command.store_if_present()?
    );
    let mut src = match sessions.open(&config.source) {
        Err(e) if config.source.columns_from_grants() => return Err(e),
        opened => opened,
    };
    let mut planned = Vec::new();
    for export in &exports {
        if export.mode != ExportMode::Cdc {
            let one = plan_and_admit(
                Probe {
                    engines,
                    warehouses,
                    src: &mut src,
                    cut_chunks: whole_run,
                },
                state.as_deref(),
                config,
                export,
                config_path,
                flags,
                params,
            );
            planned.push((export.name.clone(), one));
            continue;
        }
        if !whole_run || seeded!("check-skips-cdc-baseline-leg", true, false) {
            continue;
        }
        let shared = without_limits(&mut src)?;
        let stream = Stream {
            engines,
            warehouses,
            config,
            export,
            config_path,
            kept: sessions,
        };
        if let Some(Err(e)) = state
            .as_ref()
            .filter(|_| seeded!("check-skips-the-state-write", false, true))
            .map(|s| crate::pipeline::job::ledger::refuse_an_unwritable_state(s, &export.name))
        {
            planned.push((export.name.clone(), Err(e)));
            continue;
        }
        let admitted = AdmittedStream::of(stream, state.as_deref(), shared, Asker::Rehearsal)
            .and_then(|admitted| admitted.rehearse(state.as_deref()))
            .and_then(|legs| {
                refuse_recorded_unit(
                    assembly,
                    state.as_deref(),
                    config,
                    export,
                    config_dir,
                    params,
                )
                .map(|()| legs)
            });
        let admitted = admitted.and_then(|legs| {
            if let Ok(s) = src.as_deref_mut() {
                refuse_stream_columns(s, config, export, config_dir, params)?;
            }
            rehearse_stream_prefixes(export).map(|()| legs)
        });
        match admitted {
            Ok(legs) => {
                for leg in legs {
                    let one = plan_and_admit(
                        Probe {
                            engines,
                            warehouses,
                            src: &mut src,
                            cut_chunks: whole_run,
                        },
                        state.as_deref(),
                        config,
                        &leg,
                        config_path,
                        flags,
                        params,
                    );
                    planned.push((leg.name.clone(), one));
                }
            }
            Err(e) => planned.push((export.name.clone(), Err(e))),
        }
    }
    if let Ok(src) = src {
        sessions.keep(src);
    }
    Ok(planned)
}

/// The stream-side verdict of each CDC export, with any baseline leg it still has pending: the refusal `check` raises and `run` raises when its stream opens.
pub fn stream_verdicts(
    config: &Config,
    refuse: impl Fn(&ExportConfig, &crate::types::ColumnOverrides) -> Result<()>,
) -> Vec<(String, Result<()>)> {
    config
        .exports
        .iter()
        .filter(|e| e.mode == ExportMode::Cdc)
        .map(|export| {
            let verdict = crate::plan::parse_column_overrides_pub(&export.columns, &export.name)
                .and_then(|overrides| refuse(export, &overrides));
            (export.name.clone(), verdict)
        })
        .collect()
}

/// The refusal `rivet plan` raises for an export that cannot be sealed: a plan holding the `{partition}` token.
pub(crate) fn refuse_to_seal(plan: &ResolvedRunPlan) -> Result<()> {
    unexpanded_partition_error(plan).map_or(Ok(()), Err)
}

/// `build_plan` without the run's validate, reconcile or resume, its error coded as every caller codes it.
pub(crate) fn build_plan_coded(
    engines: crate::source::engine_interface::Engines,
    config: &crate::config::Config,
    export: &crate::config::ExportConfig,
    config_dir: &std::path::Path,
    params: Option<&BTreeMap<String, String>>,
) -> crate::error::Result<crate::plan::ResolvedRunPlan> {
    crate::plan::build_plan(engines.of, config, export, config_dir, params)
        .map_err(missing_relation_of(export))
}

/// The coder every caller of `build_plan` maps its error through, so a relation the source does not hold is SOURCE_TABLE_NOT_FOUND on every command.
pub fn missing_relation_of(
    export: &crate::config::ExportConfig,
) -> impl Fn(anyhow::Error) -> anyhow::Error + '_ {
    move |e| {
        crate::source::code_a_missing_relation(
            e,
            &export.name,
            export.table.as_deref(),
            export.query.as_deref(),
        )
    }
}

#[cfg(any(test, feature = "testkit"))]
/// Fixtures the planning tests share with the tests that grade planning over the real engines.
pub mod test_support {
    use crate::config::{Config, ExportConfig};
    use crate::error::Result;
    use crate::pipeline::planning;

    /// `planned` as if it had met every refusal of its run.
    pub fn admitted(planned: planning::PlannedExport) -> planning::AdmittedExport {
        planning::AdmittedExport {
            planned,
            rehearsed: crate::pipeline::stored_progress::Rehearsed::for_tests(),
        }
    }

    pub fn one_export_config(source_type: &str, extra: &str) -> Result<Config> {
        Config::from_yaml(&format!(
            "source: {{ type: {source_type}, url: \"{source_type}://u:p@127.0.0.1:1/db\"{extra} }}\n\
             exports:\n\
             \x20 - name: e\n    table: t\n    mode: full\n    format: parquet\n\
             \x20   destination: {{ type: local, path: ./out }}\n"
        ))
    }

    pub fn stream_leg(config: &Config) -> ExportConfig {
        let Some(mut export) = config.exports.first().cloned() else {
            rivet_core::test_panic!("the config declares no export");
        };
        export.snapshot_parent = Some("parent".into());
        export
    }

    /// A stream leg of `config` that names `parent` as its snapshot parent.
    pub fn named_leg(config: &Config, parent: &str) -> ExportConfig {
        let mut export = stream_leg(config);
        export.snapshot_parent = Some(parent.into());
        export
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::planning::plan_run_over;
    use crate::pipeline::planning::test_support::*;
    use crate::pipeline::sessions::RunSessions;
    use crate::state::CommandState;

    /// A run's validate, reconcile, resume and strict switches each reach the plan flags, one at a time.
    #[test]
    fn plan_flags_of_a_run_carry_each_switch() {
        let base = crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, true, false);
        let flags = |opts: &crate::pipeline::RunOptions<'_>| {
            let f = PlanFlags::of_run(opts);
            (f.validate, f.reconcile, f.resume, f.strict)
        };
        assert_eq!(flags(&base), (false, false, false, false));
        let on = |set: fn(&mut crate::pipeline::RunOptions<'_>)| {
            let mut opts = base;
            set(&mut opts);
            flags(&opts)
        };
        assert_eq!(on(|o| o.validate = true), (true, false, false, false));
        assert_eq!(on(|o| o.reconcile = true), (false, true, false, false));
        assert_eq!(on(|o| o.resume = true), (false, false, true, false));
        assert_eq!(on(|o| o.strict = true), (false, false, false, true));
    }

    use crate::config::Config;
    use crate::error::Result;
    use crate::pipeline::planning::{
        AdmittedExport, PlanFlags, admit_columns, connected, described_statement,
        plan_batch_export, plan_run, refuse_recorded_unit, refuse_stream_columns, refuse_to_seal,
        refuse_uncuttable_chunks, refuse_unless_the_source_was_away, refuse_unreadable_statement,
        without_limits,
    };
    use crate::source::Source;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::state::StateStore;
    use std::path::Path;

    /// A connected source is handed to the plan, a failed connection is not.
    #[test]
    fn a_plan_is_given_the_connection_it_has() {
        let mut up: Result<Box<dyn Source>> = Ok(Box::new(ScriptedSource::default()));
        assert!(connected(&mut up).is_some());
        let mut down: Result<Box<dyn Source>> = Err(test_anyhow!("refused"));
        assert!(connected(&mut down).is_none());
    }

    /// A stream is asked over the same connection, whose limits are set anew first.
    #[test]
    fn a_stream_is_given_the_connection_without_the_last_limits() {
        let set = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut source = ScriptedSource::default();
        let counted = set.clone();
        source.limited = Box::new(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        });
        let mut up: Result<Box<dyn Source>> = Ok(Box::new(source));
        assert!(without_limits(&mut up).unwrap().is_some());
        assert_eq!(set.load(std::sync::atomic::Ordering::Relaxed), 1);
        let mut down: Result<Box<dyn Source>> = Err(test_anyhow!("refused"));
        assert!(without_limits(&mut down).unwrap().is_none());
    }

    /// A source that answers the column probe with one Lossy column.
    fn lossy_source() -> ScriptedSource {
        use crate::types::{RivetType, SourceColumn, TypeFidelity, TypeMapping};
        let mut m = TypeMapping::from_source(
            &SourceColumn::simple("ts", "timestamp(9)", true),
            RivetType::String,
        );
        m.fidelity = TypeFidelity::Lossy;
        probing(vec![m])
    }

    /// A source that answers the column probe with the mappings it was given.
    fn probing(mappings: Vec<crate::types::TypeMapping>) -> ScriptedSource {
        ScriptedSource::over(ScriptedCatalog::default().mapping(mappings)).exports_nothing()
    }

    /// A recorded microsecond column makes the planning guard read the source; without a state there is nothing to read.
    #[test]
    fn planning_meets_the_recorded_unit_guard_through_the_state() {
        let (_, config, state) = crate::pipeline::load_spec::tests::kept_microseconds();
        let guard = |state| {
            refuse_recorded_unit(
                crate::pipeline::TEST_ASSEMBLY,
                state,
                &config,
                &config.exports[0],
                Path::new("."),
                None,
            )
        };
        guard(Some(&state)).expect_err("the source is read");
        guard(None).unwrap();
    }

    /// The batch plan refuses an unmeetable `verify: content` under `--validate` alone and `--reconcile` alone.
    #[test]
    fn either_validation_flag_makes_the_batch_plan_refuse_an_unmeetable_content_verify() {
        let mut config = one_export_config("postgres", "").unwrap();
        config.exports[0].verify = crate::config::VerifyMode::Content;
        for (validate, reconcile) in [(true, false), (false, true)] {
            let flags = PlanFlags {
                validate,
                reconcile,
                ..PlanFlags::default()
            };
            let export = &config.exports[0];
            let err = plan_batch_export(
                crate::pipeline::TEST_ENGINES,
                None,
                &config,
                export,
                Path::new("."),
                flags,
                None,
            )
            .err()
            .expect("a validated export `content` cannot pass");
            crate::error::assert_coded(&err, "RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE", 1);
        }
    }

    /// The catalog admission refuses a Lossy column under `--strict` and admits it otherwise.
    #[test]
    fn admit_columns_refuses_a_lossy_column_only_under_strict() {
        let config = one_export_config("postgres", "").unwrap();
        let plan = crate::plan::test_support::test_plan();
        let admit = |strict: bool| {
            admit_columns(
                (&mut lossy_source(), None),
                &config,
                &plan,
                &config.exports[0],
                Path::new("."),
                None,
                strict,
            )
        };
        assert!(admit(false).is_ok());
        let err = admit(true).unwrap_err();
        assert!(format!("{err:#}").contains("ts"), "{err:#}");
    }

    /// The admission refuses, before any read, what `run` refuses by code: a column no Arrow type carries and a column the format cannot write; and admits the same columns where the run writes them.
    #[test]
    fn admit_columns_refuses_unmapped_and_unwritable_columns_and_admits_the_rest() {
        use crate::config::FormatType;
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let col = |name: &str, t: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(name, "native", true), t)
        };
        let unmapped = || {
            col(
                "net",
                RivetType::Unsupported {
                    native_type: "cidr".into(),
                    reason: "no arrow type".into(),
                },
            )
        };
        let wide = || {
            col(
                "n",
                RivetType::List {
                    inner: Box::new(RivetType::List {
                        inner: Box::new(RivetType::String),
                    }),
                },
            )
        };
        let config = one_export_config("postgres", "").unwrap();
        let admit = |m: TypeMapping, format: FormatType, strict: bool| {
            let mut plan = crate::plan::test_support::test_plan();
            plan.format = format;
            admit_columns(
                (&mut probing(vec![m]), None),
                &config,
                &plan,
                &config.exports[0],
                Path::new("."),
                None,
                strict,
            )
        };
        for strict in [false, true] {
            for format in [FormatType::Parquet, FormatType::Csv] {
                let err = admit(unmapped(), format, strict).unwrap_err();
                assert_eq!(
                    crate::error::error_code(&err),
                    Some("RIVET_TYPE_UNSAFE_MAPPING")
                );
                assert!(
                    format!("{err:#}").contains("1 column(s) need a `columns:` declaration"),
                    "{err:#}"
                );
            }
            let err = admit(wide(), FormatType::Csv, strict).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED")
            );
            assert!(admit(wide(), FormatType::Parquet, strict).is_ok());
            assert!(admit(col("id", RivetType::Int64), FormatType::Csv, strict).is_ok());
        }
    }

    /// An int64 column of each name.
    fn int_columns(names: &[&str]) -> Vec<crate::types::TypeMapping> {
        let column = |n: &&str| {
            let source = crate::types::SourceColumn::simple(*n, "native", true);
            crate::types::TypeMapping::from_source(&source, crate::types::RivetType::Int64)
        };
        names.iter().map(column).collect()
    }

    /// The code of a refusal, `None` for a pass.
    fn code_of<T>(verdict: Result<T>) -> Option<&'static str> {
        verdict.err().and_then(|e| crate::error::error_code(&e))
    }

    /// The admission refuses a rule on a column the export lacks and a column named like one rivet adds, as the sink does, and admits a delivered one.
    #[test]
    fn admit_columns_refuses_declared_columns_the_export_lacks() {
        use crate::config::RowHash;
        let config = one_export_config("postgres", "").unwrap();
        let admit = |columns: &[&str], hash: RowHash, unique: &str| {
            let mut plan = crate::plan::test_support::test_plan();
            plan.meta_columns.row_hash = hash;
            plan.quality =
                Some(serde_yaml_ng::from_str(&format!("unique_columns: [{unique}]")).unwrap());
            code_of(admit_columns(
                (&mut probing(int_columns(columns)), None),
                &config,
                &plan,
                &config.exports[0],
                Path::new("."),
                None,
                false,
            ))
        };
        let id = || RowHash::Columns(vec!["id".into()]);
        assert_eq!(admit(&["id"], id(), "id"), None);
        assert_eq!(
            admit(&["id"], id(), "nope"),
            Some("RIVET_CONFIG_QUALITY_COLUMN_UNKNOWN")
        );
        assert_eq!(
            admit(&["id"], RowHash::Columns(vec!["nope".into()]), "id"),
            Some("RIVET_CONFIG_ROW_HASH_INVALID")
        );
        assert_eq!(
            admit(&["id", "_rivet_row_hash"], id(), "id"),
            Some("RIVET_CONFIG_META_COLUMN_COLLISION")
        );
    }

    /// A statement the source refuses is refused ahead of the run by the run's code; a read it would retry is left to the run.
    #[test]
    fn a_refused_statement_is_refused_and_an_absent_source_is_left_to_the_run() {
        let refused = refuse_unless_the_source_was_away(anyhow::Error::msg("syntax error"));
        assert_eq!(code_of(refused), Some("RIVET_SOURCE_QUERY_FAILED"));
        let named =
            crate::error::coded(crate::error::codes::SOURCE_TABLE_NOT_FOUND, "no such table");
        assert_eq!(
            code_of(refuse_unless_the_source_was_away(named)),
            Some("RIVET_SOURCE_TABLE_NOT_FOUND")
        );
        let away = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        refuse_unless_the_source_was_away(anyhow::Error::uncoded(away)).unwrap();
    }

    /// The statement of a `time_window` export is described at the source, and a full one is not.
    #[test]
    fn an_unreadable_statement_is_refused_and_a_full_read_is_not_asked() {
        let ask = |strategy| {
            let mut plan = crate::plan::test_support::test_plan();
            plan.strategy = strategy;
            let catalog = ScriptedCatalog::default().mapping_fails("no such column");
            refuse_unreadable_statement(&mut ScriptedSource::over(catalog), &plan, &[])
        };
        ask(crate::plan::ExtractionStrategy::Snapshot).unwrap();
        let window = crate::plan::ExtractionStrategy::TimeWindow {
            column: "ts".into(),
            column_type: crate::config::TimeColumnType::Timestamp,
            days_window: 7,
        };
        for strategy in [window, incremental_on("id")] {
            let err = ask(strategy).unwrap_err();
            assert!(format!("{err:#}").contains("no such column"), "{err:#}");
        }
    }

    /// An incremental strategy on `cursor` that settles on `nope`.
    fn incremental_on(cursor: &str) -> crate::plan::ExtractionStrategy {
        crate::plan::ExtractionStrategy::Incremental(
            crate::source::cursor_plan::IncrementalCursorPlan {
                primary_column: cursor.into(),
                fallback_column: None,
                mode: crate::config::IncrementalCursorMode::SingleColumn,
                settle: Some(crate::source::cursor_plan::SettlePlan {
                    column: Some("nope".into()),
                    after_secs: 60,
                }),
            },
        )
    }

    /// The statement described for an incremental read names its cursor and its settle column, and a cursor in another case is refused.
    #[test]
    fn an_incremental_read_is_described_with_its_columns_and_refused_by_its_case() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.strategy = incremental_on("ID");
        let query = described_statement(&plan).unwrap().unwrap();
        assert!(query.contains("\"ID\" IS NOT NULL"), "{query}");
        assert!(query.contains("\"nope\" <"), "{query}");
        let ask = |columns: &[&str]| {
            let names: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
            let mut src = ScriptedSource::over(ScriptedCatalog::default());
            code_of(refuse_unreadable_statement(&mut src, &plan, &names))
        };
        assert_eq!(ask(&["ID"]), None);
        assert_eq!(ask(&["id"]), Some("RIVET_CONFIG_CURSOR_COLUMN_CASE"));
    }

    /// A chunk key whose span cannot be cut is refused before the run, and an empty table is not.
    #[test]
    fn a_chunk_key_that_cannot_be_cut_is_refused() {
        let ask = |span: Option<i64>| {
            let mut plan = crate::plan::test_support::test_plan();
            plan.strategy = crate::plan::ExtractionStrategy::Chunked(crate::plan::ChunkedPlan {
                column: "id".into(),
                chunk_size: 10,
                chunk_count: None,
                parallel: 1,
                by_days: None,
                checkpoint: false,
                max_attempts: 1,
            });
            let mut ends = [span.map(|_| 0), span].into_iter();
            let mut src = ScriptedSource::over(ScriptedCatalog::default().nullable(false))
                .scalar_with(move |sql| {
                    Ok(match sql {
                        s if s.contains("IS NULL") => None,
                        s if s.contains("COUNT") => Some("0".into()),
                        _ => ends.next().flatten().map(|n: i64| n.to_string()),
                    })
                });
            code_of(refuse_uncuttable_chunks(&mut src, &plan))
        };
        assert_eq!(ask(Some(i64::MAX)), Some("RIVET_PLAN_CHUNK_KEY_SPARSE"));
        assert_eq!(ask(None), None);
    }

    /// A stream whose table holds a reserved name or lacks a `row_hash` column is refused; a table that cannot be described is left to the run.
    #[test]
    fn a_stream_is_refused_by_the_columns_of_its_table() {
        use crate::config::RowHash;
        let config = one_export_config("postgres", "").unwrap();
        let mut export = config.exports[0].clone();
        export.mode = crate::config::ExportMode::Cdc;
        let mut ask = |catalog: ScriptedCatalog, hash: RowHash| {
            export.meta_columns.row_hash = hash;
            let mut src = ScriptedSource::over(catalog);
            code_of(refuse_stream_columns(
                &mut src,
                &config,
                &export,
                Path::new("."),
                None,
            ))
        };
        let over = |names: &[&str]| ScriptedCatalog::default().mapping(int_columns(names));
        let all = || RowHash::All(true);
        assert_eq!(ask(over(&["id"]), all()), None);
        assert_eq!(
            ask(over(&["id", "__op"]), RowHash::All(false)),
            Some("RIVET_LOAD_RESERVED_COLUMN")
        );
        assert_eq!(
            ask(over(&["id", "_rivet_row_hash"]), all()),
            Some("RIVET_CONFIG_META_COLUMN_COLLISION")
        );
        assert_eq!(
            ask(over(&["id"]), RowHash::Columns(vec!["nope".into()])),
            Some("RIVET_CONFIG_ROW_HASH_INVALID")
        );
        let mute = ScriptedCatalog::default().mapping_fails("gone");
        assert_eq!(ask(mute, all()), None);
    }

    /// A stream whose `load.pk` names a missing column is refused by its code, and one keyed by a real column passes.
    #[test]
    fn a_stream_is_refused_by_the_key_its_table_does_not_have() {
        for (key, code) in [
            ("id", None),
            ("nope", Some("RIVET_LOAD_KEY_COLUMN_INVALID")),
        ] {
            let mut config = one_export_config("postgres", "").unwrap();
            config.load = Some(
                serde_yaml_ng::from_str(&format!(
                    "{{ target: bigquery, project: p, dataset: d, pk: [{key}] }}"
                ))
                .unwrap(),
            );
            let mut export = config.exports[0].clone();
            export.mode = crate::config::ExportMode::Cdc;
            let mut src =
                ScriptedSource::over(ScriptedCatalog::default().mapping(int_columns(&["id"])));
            let said = refuse_stream_columns(&mut src, &config, &export, Path::new("."), None);
            assert_eq!(code_of(said), code, "{key}");
        }
    }

    /// Under `columns_from: grants` the stream's columns are described by the readable ones alone, and an unanswered catalog refuses nothing.
    #[test]
    fn a_stream_under_grants_is_judged_by_its_readable_columns() {
        let config = |grants: bool| {
            let policy = if grants { ", columns_from: grants" } else { "" };
            one_export_config("postgres", policy).unwrap()
        };
        let mut export = config(true).exports.remove(0);
        export.mode = crate::config::ExportMode::Cdc;
        let describes = || {
            ScriptedCatalog::default().mapping_with(|query, _| {
                Ok(int_columns(match query {
                    "SELECT id FROM t" => &["id"],
                    _ => &["id", "__op"],
                }))
            })
        };
        let readable = crate::source::cdc::ReadableColumns {
            columns: vec!["id".into()],
            select: crate::sql::Statement::in_test("SELECT id FROM t"),
            unreadable: Vec::new(),
        };
        let ask = |catalog: ScriptedCatalog, grants: bool| {
            let mut src = ScriptedSource::over(catalog);
            code_of(refuse_stream_columns(
                &mut src,
                &config(grants),
                &export,
                Path::new("."),
                None,
            ))
        };
        let whole = crate::source::cdc::ReadableColumns {
            select: crate::sql::Statement::in_test("SELECT id, __op FROM t"),
            ..readable.clone()
        };
        assert_eq!(ask(describes().readable("t", readable), true), None);
        assert_eq!(
            ask(describes().readable("t", whole), true),
            Some("RIVET_LOAD_RESERVED_COLUMN")
        );
        assert_eq!(ask(describes(), true), None);
        assert_eq!(ask(describes(), false), Some("RIVET_LOAD_RESERVED_COLUMN"));
    }

    /// Sealing refuses a destination holding `{partition}` by code and passes an expanded one.
    #[test]
    fn refuse_to_seal_refuses_the_partition_token_and_passes_an_expanded_plan() {
        let plan = crate::plan::test_support::test_plan();
        assert!(refuse_to_seal(&plan).is_ok());
        for in_prefix in [false, true] {
            let mut p = plan.clone();
            if in_prefix {
                p.destination.prefix = Some("x/{partition}".into());
            } else {
                p.destination.path = Some("./out/{partition}".into());
            }
            let err = refuse_to_seal(&p).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED", 1);
        }
    }

    /// A config of one incremental export `orders` progressing on `cursor` and delivering to `out`, written beside its state.
    fn incremental_config(dir: &Path, cursor: &str, out: &str) -> Config {
        let path = dir.join("rivet.yaml");
        std::fs::write(
            &path,
            format!(
                "source: {{ type: postgres, url: \"postgres://u:p@127.0.0.1:1/db\" }}\n\
                 exports:\n  - name: orders\n    table: orders\n    mode: incremental\n\
                 \x20   cursor_column: {cursor}\n    format: parquet\n\
                 \x20   destination: {{ type: local, path: \"{}\" }}\n",
                dir.join(out).display()
            ),
        )
        .unwrap();
        Config::load_with_params(path.to_str().unwrap(), None).unwrap()
    }

    /// The verdict of `orders` as `plan_run` plans it over the state beside the config in `dir`.
    fn verdict_of_orders(config: &Config, dir: &Path) -> Result<AdmittedExport> {
        let mut planned = plan_run(
            crate::pipeline::TEST_ASSEMBLY,
            config,
            &CommandState::of(dir.join("rivet.yaml").to_str().unwrap()),
            None,
            None,
            PlanFlags::default(),
            false,
        )
        .unwrap();
        assert_eq!(planned.len(), 1);
        planned.remove(0).1
    }

    /// The plan asks over the connection the sessions keep and hands it back.
    #[test]
    fn the_plan_hands_back_the_connection_it_asked_over() {
        use crate::source::engine_interface::KeptConnections as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        let mut config = incremental_config(dir.path(), "updated_at", "out");
        config.source.columns_from = Some(crate::config::ColumnsFrom::Grants);
        let sessions = RunSessions::of_questions(crate::pipeline::TEST_ASSEMBLY);
        let kept = crate::source::catalog::scripted::ScriptedSource::default();
        sessions.give(Box::new(kept.context("kept")));
        let (path, flags) = (path.to_str().unwrap(), PlanFlags::default());
        let planned = plan_run_over(
            &sessions,
            &config,
            &CommandState::of(path),
            None,
            None,
            flags,
            false,
        );
        assert!(planned.is_ok(), "no connection of its own is opened");
        let told = sessions.take().and_then(|mut src| src.server_context());
        assert_eq!(told.as_deref(), Some("kept"));
    }

    /// A source that cannot be opened stops the whole plan under `columns_from: grants`, which reads it first, and leaves each export its own verdict otherwise.
    #[test]
    fn an_unopened_source_stops_the_plan_only_under_grants() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        let mut config = incremental_config(dir.path(), "updated_at", "out");
        let mut planned = |policy| {
            config.source.columns_from = policy;
            let assembly = crate::pipeline::TEST_ASSEMBLY;
            let (path, flags) = (path.to_str().unwrap(), PlanFlags::default());
            plan_run(
                assembly,
                &config,
                &CommandState::of(path),
                None,
                None,
                flags,
                false,
            )
            .map(|all| all.len())
        };
        assert_eq!(planned(None).unwrap(), 1);
        assert!(planned(Some(crate::config::ColumnsFrom::Grants)).is_err());
    }

    /// The columns of every `export_state` row, in a fixed order, read from the SQLite file in `dir`.
    fn stored_rows(dir: &Path) -> Vec<String> {
        let conn = rusqlite::Connection::open(dir.join(".rivet_state.db")).unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT export_name || '|' || prefix || '|' || COALESCE(last_cursor_value, '-') \
                 || '|' || COALESCE(cursor_column, '-') || '|' || COALESCE(stream, '-') \
                 || '|' || COALESCE(destination, '-') FROM export_state ORDER BY 1",
            )
            .unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    }

    /// `plan_run` refuses what `run` refuses over the stored cursor (another column, another destination), leaves the state rows as they were, and does not create a state that is not there.
    #[test]
    fn plan_run_refuses_the_stored_progress_run_refuses_and_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (dir, config_path) = (dir.path(), dir.path().join("rivet.yaml"));
        let wrote = incremental_config(dir, "updated_at", "out");
        assert!(
            verdict_of_orders(&wrote, dir).is_ok(),
            "no state: nothing to refuse"
        );
        assert!(
            !dir.join(".rivet_state.db").exists(),
            "planning created a state"
        );

        let state = StateStore::open(config_path.to_str().unwrap()).unwrap();
        let key = crate::plan::build_plan(
            crate::pipeline::TEST_ENGINES.of,
            &wrote,
            &wrote.exports[0],
            dir,
            None,
        )
        .unwrap()
        .progress_key();
        state.cursors().update_with_column(&key, "10").unwrap();
        let before = stored_rows(dir);
        assert_eq!(before.len(), 1, "{before:?}");

        assert!(
            verdict_of_orders(&wrote, dir).is_ok(),
            "the config that wrote the cursor continues from it"
        );
        let switched = incremental_config(dir, "id", "out");
        let err = verdict_of_orders(&switched, dir)
            .err()
            .expect("another cursor column");
        crate::error::assert_coded(&err, "RIVET_STATE_CURSOR_OWNER_MISMATCH", 5);
        let moved = incremental_config(dir, "updated_at", "out2");
        let err = verdict_of_orders(&moved, dir)
            .err()
            .expect("another destination");
        crate::error::assert_coded(&err, "RIVET_STATE_CURSOR_DESTINATION_MISMATCH", 5);
        assert_eq!(stored_rows(dir), before, "planning wrote to the state");
    }

    /// A legacy row `claim` would complete is left incomplete, and a `mode: full` export over a cursor another column wrote is no refusal.
    #[test]
    fn plan_run_leaves_a_legacy_row_incomplete_and_passes_a_full_export() {
        let dir = tempfile::tempdir().unwrap();
        let (dir, config_path) = (dir.path(), dir.path().join("rivet.yaml"));
        let config = incremental_config(dir, "updated_at", "out");
        let state = StateStore::open(config_path.to_str().unwrap()).unwrap();
        state.cursors().update_legacy("orders", "10").unwrap();
        let before = stored_rows(dir);
        assert!(
            verdict_of_orders(&config, dir).is_ok(),
            "a legacy cursor without an owner is adopted by run"
        );
        assert_eq!(
            stored_rows(dir),
            before,
            "planning completed the legacy row"
        );
        let key = crate::plan::build_plan(
            crate::pipeline::TEST_ENGINES.of,
            &config,
            &config.exports[0],
            dir,
            None,
        )
        .unwrap()
        .progress_key();
        state.progress().claim(key).unwrap();
        assert_ne!(stored_rows(dir), before, "run's claim does complete it");

        let full = std::fs::read_to_string(dir.join("rivet.yaml"))
            .unwrap()
            .replace("mode: incremental", "mode: full")
            .replace("    cursor_column: updated_at\n", "");
        std::fs::write(dir.join("rivet.yaml"), full).unwrap();
        let full =
            Config::load_with_params(dir.join("rivet.yaml").to_str().unwrap(), None).unwrap();
        assert!(
            verdict_of_orders(&full, dir).is_ok(),
            "a full export reads no cursor"
        );
    }
}
