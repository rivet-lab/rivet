//! The decisions `run` takes before its first write, taken by `check`, `doctor` and `plan` through the same functions.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{Config, ExportConfig, ExportMode};
use crate::error::Result;
use crate::plan::ResolvedRunPlan;
use crate::plan::validate::Diagnostic;
use crate::source::Source;
use crate::state::StateStore;

use super::job::{
    log_plan_diagnostics, plan_open_columns, settle_columns_are_temporal,
    unexpanded_partition_error, unsettled_timestamp_cursor_warning,
};
use super::run_set::RunSet;

/// The run-only switches that change what a plan decides.
#[derive(Clone, Copy, Default)]
pub(crate) struct PlanFlags {
    pub validate: bool,
    pub reconcile: bool,
    pub resume: bool,
    pub strict: bool,
}

impl PlanFlags {
    /// The flags of a `run`: its validate, reconcile, resume and strict switches.
    pub(crate) fn of_run(opts: &super::RunOptions<'_>) -> Self {
        Self {
            validate: opts.validate,
            reconcile: opts.reconcile,
            resume: opts.resume,
            strict: opts.strict,
        }
    }
}

/// One batch export as run would plan it: its plan and the non-refusing diagnostics.
pub(crate) struct PlannedExport {
    pub plan: ResolvedRunPlan,
    pub diags: Vec<Diagnostic>,
}

/// The batch plan of one export, with a missing relation coded and a rejected plan refused: the one build `run` executes.
pub(crate) fn plan_batch_export(
    engines: crate::source::engine_interface::Engines,
    probe: Option<&mut dyn Source>,
    config: &Config,
    export: &ExportConfig,
    config_dir: &Path,
    flags: PlanFlags,
    params: Option<&HashMap<String, String>>,
) -> Result<PlannedExport> {
    if flags.validate || flags.reconcile {
        refuse_unvalidatable_export(export)?;
    }
    let mut probe = probe;
    #[expect(clippy::as_conversions)]
    let plan = crate::plan::build::build_plan_on(
        probe.as_deref_mut().map(|s| s as &mut dyn Source),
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
    #[expect(clippy::as_conversions)]
    refuse_mssql_datetime_text_in_a_cdc_baseline(
        engines,
        probe.as_mut().map(|p| &mut **p as &mut dyn Source),
        config,
        export,
        &plan,
        |source| crate::plan::build::connect_source(engines.of, source),
    )?;
    refuse_text_the_stream_renders_otherwise(engines, config, export, &plan, probe, |source| {
        crate::plan::build::connect_source(engines.of, source)
    })?;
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

/// Refuses a CDC baseline leg that declares `text` over a SQL Server date-time: the leg delivers the server's own text, the change stream renders the same cell in its own form into the same `__changes` log; a source it cannot read leaves the guard with a warning and no refusal.
fn refuse_mssql_datetime_text_in_a_cdc_baseline(
    engines: crate::source::engine_interface::Engines,
    probe: Option<&mut dyn Source>,
    config: &Config,
    export: &ExportConfig,
    plan: &ResolvedRunPlan,
    connect: impl FnOnce(&crate::config::SourceConfig) -> Result<Box<dyn Source>>,
) -> Result<()> {
    let source_type = config.source.source_type;
    if seeded!("cdc-leg-mssql-datetime-text", true, false) {
        return Ok(());
    }
    let Some(parent) = mssql_cdc_baseline_parent(
        export.snapshot_parent.as_deref(),
        source_type,
        &plan.column_overrides,
    ) else {
        return Ok(());
    };
    let Some(detected) =
        catalog_for_text_check(parent, &config.source, &plan.base_query, probe, connect)
    else {
        return Ok(());
    };
    refuse_mssql_datetime_text_declared(
        Some(parent),
        (engines.of)(source_type).types(),
        &detected,
        &plan.column_overrides,
    )
}

/// The parent export when this is a SQL Server CDC baseline leg that declares a `columns:` override `text`.
fn mssql_cdc_baseline_parent<'a>(
    snapshot_parent: Option<&'a str>,
    source_type: crate::config::SourceType,
    overrides: &crate::types::ColumnOverrides,
) -> Option<&'a str> {
    snapshot_parent.filter(|_| {
        source_type == crate::config::SourceType::Mssql
            && crate::types::override_table::declares_text(overrides)
    })
}

/// The coded refusal for a SQL Server CDC baseline leg whose `overrides` declare text over a column of `detected` that is a date-time.
fn refuse_mssql_datetime_text_declared(
    snapshot_parent: Option<&str>,
    types: &dyn crate::types::EngineTypes,
    detected: &[crate::types::TypeMapping],
    overrides: &crate::types::ColumnOverrides,
) -> Result<()> {
    let Some(parent) = mssql_cdc_baseline_parent(snapshot_parent, types.source_type(), overrides)
    else {
        return Ok(());
    };
    crate::types::override_table::refuse_cdc_text_declaration(
        types,
        crate::types::override_table::CdcLeg::Baseline(parent),
        detected,
        overrides,
    )
}

/// Refuses a CDC baseline leg that declares `text` over a column the server renders as text, which the change stream renders in its own form into the same `__changes` log; a source it cannot read leaves the guard with a warning and no refusal.
fn refuse_text_the_stream_renders_otherwise(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    export: &ExportConfig,
    plan: &ResolvedRunPlan,
    probe: Option<&mut dyn Source>,
    connect: impl FnOnce(&crate::config::SourceConfig) -> Result<Box<dyn Source>>,
) -> Result<()> {
    use crate::types::override_table::{CdcLeg, declares_text, refuse_cdc_text_declaration};
    let Some(parent) = export.snapshot_parent.as_deref() else {
        return Ok(());
    };
    if seeded!("cdc-leg-text-declaration", true, false) {
        return Ok(());
    }
    if !declares_text(&plan.column_overrides)
        || config.source.source_type != crate::config::SourceType::Postgres
    {
        return Ok(());
    }
    let Some(detected) =
        catalog_for_text_check(parent, &config.source, &plan.base_query, probe, connect)
    else {
        return Ok(());
    };
    refuse_cdc_text_declaration(
        (engines.of)(config.source.source_type).types(),
        CdcLeg::Baseline(parent),
        &detected,
        &plan.column_overrides,
    )
}

/// The catalog a baseline leg's text check reads, on the caller's probe or on a connection opened for it; a source it cannot connect to or describe draws the unchecked warning and no catalog.
fn catalog_for_text_check(
    parent: &str,
    source: &crate::config::SourceConfig,
    base_query: &str,
    probe: Option<&mut dyn Source>,
    connect: impl FnOnce(&crate::config::SourceConfig) -> Result<Box<dyn Source>>,
) -> Option<Vec<crate::types::TypeMapping>> {
    let mut own;
    let src: &mut dyn Source = match probe {
        Some(probe) => probe,
        None => match connect(source) {
            Ok(connected) => {
                own = connected;
                own.as_mut()
            }
            Err(e) => {
                warn_text_declaration_unchecked(parent, "connect", &e);
                return None;
            }
        },
    };
    match src
        .catalog()
        .type_mappings(base_query, &crate::types::ColumnOverrides::new())
    {
        Ok(detected) => Some(detected),
        Err(e) => {
            warn_text_declaration_unchecked(parent, "describe", &e);
            None
        }
    }
}

/// The warning that the text-declaration check of a baseline leg did not run because the source could not be read.
fn warn_text_declaration_unchecked(parent: &str, step: &str, cause: &anyhow::Error) {
    log::warn!(
        "export '{parent}': the check of its `columns:` text declarations against the source did not run, the {step} failed: {}; a date, time, timestamp or array column declared `text` there was not checked against the change stream's rendering",
        crate::redact::redact_error(cause)
    );
}

/// The refusals the source's own catalog decides before a write: an override the wire type cannot take, a missing relation, a strict or settle column.
pub(crate) fn admit_columns(
    src: &mut dyn Source,
    config: &Config,
    plan: &ResolvedRunPlan,
    export: &ExportConfig,
    config_dir: &Path,
    params: Option<&HashMap<String, String>>,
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
    let mappings = match crate::plan::type_probe::probe_mappings(
        src,
        crate::plan::type_probe::is_stream(export),
        &plan.base_query,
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
            return match crate::error::error_code(&e) {
                Some(_) => Err(e),
                None => Ok(()),
            };
        }
    };
    settle_columns_are_temporal(plan, Some(&mappings))?;
    if let Some(w) = unsettled_timestamp_cursor_warning(plan, Some(&mappings)) {
        log::warn!("{w}");
    }
    plan_open_columns(plan, &mut Some(mappings), strict)
}

/// The exports `config` runs for `export_name` with every `partition_by` expanded, as `run` selects them.
pub(crate) fn select_exports(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    export_name: Option<&str>,
    config_dir: &Path,
    params: Option<&HashMap<String, String>>,
) -> Result<Vec<ExportConfig>> {
    RunSet::select(config, export_name)?.in_process(engines, &config.source, config_dir, params)
}

/// The engine assembly and the shared source connection (or why it failed) one export is planned and admitted against.
struct Probe<'a> {
    engines: crate::source::engine_interface::Engines,
    src: &'a mut std::result::Result<Box<dyn Source>, String>,
}

/// One batch export, or one baseline leg of a CDC export, planned and then admitted against the shared source connection.
fn plan_and_admit(
    Probe { engines, src }: Probe<'_>,
    state: Option<&StateStore>,
    config: &Config,
    export: &ExportConfig,
    config_dir: &Path,
    flags: PlanFlags,
    params: Option<&HashMap<String, String>>,
) -> Result<PlannedExport> {
    #[expect(clippy::as_conversions)]
    plan_batch_export(
        engines,
        src.as_deref_mut().ok().map(|s| s as &mut dyn Source),
        config,
        export,
        config_dir,
        flags,
        params,
    )
    .and_then(|p| refuse_stored_progress(state, &p.plan).map(|()| p))
    .and_then(|p| refuse_recorded_unit(state, config, export, config_dir, params).map(|()| p))
    .and_then(|p| match src.as_deref_mut() {
        Ok(s) => {
            admit_columns(s, config, &p.plan, export, config_dir, params, flags.strict).map(|()| p)
        }
        Err(_)
            if p.plan.column_overrides.is_empty()
                || seeded!("check-unreachable-override-admitted", true, false) =>
        {
            Ok(p)
        }
        Err(cause) => Err(crate::error::coded(
            crate::error::codes::SOURCE_CONNECT_FAILED,
            format!(
                "export '{}' was not admitted: the source could not be reached, so its `columns:` overrides were not checked against the catalog: {cause}",
                export.name
            ),
        )),
    })
}

/// The refusal `run` meets claiming the progress stored for `plan`'s export, read from the state beside the config and written nowhere.
fn refuse_stored_progress(state: Option<&StateStore>, plan: &ResolvedRunPlan) -> Result<()> {
    let Some(state) = state else {
        return Ok(());
    };
    if !seeded!("check-skips-stored-progress", false, true) {
        return Ok(());
    }
    state.refuse_what_a_run_refuses(plan.progress_key(), plan.strategy.needs_cursor_state())
}

/// The recorded-unit refusal `run` meets, read from the state beside the config.
fn refuse_recorded_unit(
    state: Option<&StateStore>,
    config: &Config,
    export: &ExportConfig,
    config_dir: &Path,
    params: Option<&HashMap<String, String>>,
) -> Result<()> {
    let Some(state) = state else {
        return Ok(());
    };
    let overrides = super::load_spec::declared_overrides(config, export)?;
    super::load_spec::refuse_recorded_microseconds(
        config, export, state, config_dir, params, &overrides,
    )
}

/// Every selected batch export, and with `cdc_baseline` every selected CDC export's capture prerequisites and pending baseline legs, planned and admitted as `run` would, in run order, stopping before the first write.
pub(crate) fn plan_run(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    config_dir: &Path,
    export_name: Option<&str>,
    params: Option<&HashMap<String, String>>,
    flags: PlanFlags,
    cdc_baseline: bool,
) -> Result<Vec<(String, Result<PlannedExport>)>> {
    let exports = select_exports(engines, config, export_name, config_dir, params)?;
    let state = seeded!(
        "setup-green-over-dead-state-postgres",
        StateStore::open_beside_if_present(config_dir)
            .ok()
            .flatten(),
        StateStore::open_beside_if_present(config_dir)?
    );
    let mut src = match engines.create_source(&config.source) {
        Ok(src) => Ok(src),
        Err(e) if config.source.columns_from_grants() => {
            return Err(super::attach_connect_hint(e, &config.source));
        }
        Err(e) => Err(format!("{e:#}")),
    };
    let mut planned = Vec::new();
    for export in &exports {
        if export.mode != ExportMode::Cdc {
            let one = plan_and_admit(
                Probe {
                    engines,
                    src: &mut src,
                },
                state.as_ref(),
                config,
                export,
                config_dir,
                flags,
                params,
            );
            planned.push((export.name.clone(), one));
            continue;
        }
        if !cdc_baseline || seeded!("check-skips-cdc-baseline-leg", true, false) {
            continue;
        }
        if !seeded!("doctor-green-where-the-run-refuses", true, false)
            && let Err(e) = super::cdc_job::refuse_unmet_prerequisites(engines, config, export)
        {
            planned.push((export.name.clone(), Err(e)));
            continue;
        }
        if let Err(e) = refuse_recorded_unit(state.as_ref(), config, export, config_dir, params) {
            planned.push((export.name.clone(), Err(e)));
            continue;
        }
        match super::cdc_job::pending_snapshot_legs(engines, config, export) {
            Ok(legs) => {
                for leg in legs {
                    let one = plan_and_admit(
                        Probe {
                            engines,
                            src: &mut src,
                        },
                        state.as_ref(),
                        config,
                        &leg,
                        config_dir,
                        flags,
                        params,
                    );
                    planned.push((leg.name.clone(), one));
                }
            }
            Err(e) => planned.push((export.name.clone(), Err(e))),
        }
    }
    Ok(planned)
}

/// The stream-side verdict of each CDC export, with any baseline leg it still has pending: the refusal `check` raises and `run` raises when its stream opens.
pub(crate) fn stream_verdicts(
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
    params: Option<&std::collections::HashMap<String, String>>,
) -> crate::error::Result<crate::plan::ResolvedRunPlan> {
    crate::plan::build_plan(engines.of, config, export, config_dir, params)
        .map_err(missing_relation_of(export))
}

/// The coder every caller of `build_plan` maps its error through, so a relation the source does not hold is SOURCE_TABLE_NOT_FOUND on every command.
pub(crate) fn missing_relation_of(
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

#[cfg(test)]
mod tests {
    /// The coder every `build_plan` caller maps through names a relation the server says is missing, and passes any other error as it is.
    #[test]
    fn the_plan_coder_names_a_missing_relation_and_keeps_any_other_error() {
        use crate::connect::postgres::wire_recorder::{Answer, answering_server};
        let missing = || {
            let (url, _queries) = answering_server(Answer::Error("42P01"));
            let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
            anyhow::Error::new(client.query("SELECT 1", &[]).unwrap_err())
        };
        let export = crate::config::sample_export("orders");
        let coded = missing_relation_of(&export)(missing());
        assert_eq!(
            crate::error::code_of(&coded).map(|c| c.id),
            Some("RIVET_SOURCE_TABLE_NOT_FOUND")
        );
        let other = missing_relation_of(&export)(test_anyhow!("connection reset by peer"));
        assert_eq!(crate::error::code_of(&other), None);
    }

    /// A run's validate, reconcile, resume and strict switches each reach the plan flags, one at a time.
    #[test]
    fn plan_flags_of_a_run_carry_each_switch() {
        let base = crate::pipeline::RunOptions::apply(crate::engines::ENGINES, true, false);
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

    use super::*;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};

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

    fn one_export_config(source_type: &str, extra: &str) -> Config {
        Config::from_yaml(&format!(
            "source: {{ type: {source_type}, url: \"{source_type}://u:p@127.0.0.1:1/db\"{extra} }}\n\
             exports:\n\
             \x20 - name: e\n    table: t\n    mode: full\n    format: parquet\n\
             \x20   destination: {{ type: local, path: ./out }}\n"
        ))
        .expect("the fixture config loads")
    }

    /// A recorded microsecond column makes the planning guard read the source; without a state there is nothing to read.
    #[test]
    fn planning_meets_the_recorded_unit_guard_through_the_state() {
        let (_, config, state) = crate::pipeline::load_spec::tests::kept_microseconds();
        let guard =
            |state| refuse_recorded_unit(state, &config, &config.exports[0], Path::new("."), None);
        guard(Some(&state)).expect_err("the source is read");
        guard(None).unwrap();
    }

    /// The batch plan refuses an unmeetable `verify: content` under `--validate` alone and `--reconcile` alone.
    #[test]
    fn either_validation_flag_makes_the_batch_plan_refuse_an_unmeetable_content_verify() {
        let mut config = one_export_config("postgres", "");
        config.exports[0].verify = crate::config::VerifyMode::Content;
        for (validate, reconcile) in [(true, false), (false, true)] {
            let flags = PlanFlags {
                validate,
                reconcile,
                ..PlanFlags::default()
            };
            let export = &config.exports[0];
            let err = plan_batch_export(
                crate::engines::ENGINES,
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
        let config = one_export_config("postgres", "");
        let plan = crate::plan::test_support::test_plan();
        let admit = |strict: bool| {
            admit_columns(
                &mut lossy_source(),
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
        let config = one_export_config("postgres", "");
        let admit = |m: TypeMapping, format: FormatType, strict: bool| {
            let mut plan = crate::plan::test_support::test_plan();
            plan.format = format;
            admit_columns(
                &mut probing(vec![m]),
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

    /// A source that cannot connect stops a `columns_from: grants` plan, refuses an export whose `columns:` it could not admit, and lets an export with no override go on.
    #[test]
    fn an_unreachable_source_refuses_an_unadmitted_override_and_not_a_plain_plan() {
        let dir = Path::new(".");
        let grants = one_export_config("mysql", ", columns_from: grants");
        let err = plan_run(
            crate::engines::ENGINES,
            &grants,
            dir,
            None,
            None,
            PlanFlags::default(),
            false,
        )
        .err()
        .expect("a grants plan needs its catalog");
        assert!(format!("{err:#}").contains("127.0.0.1"), "{err:#}");
        let plain = one_export_config("mysql", "");
        let planned = plan_run(
            crate::engines::ENGINES,
            &plain,
            dir,
            None,
            None,
            PlanFlags::default(),
            false,
        )
        .unwrap();
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].0, "e");
        assert!(planned[0].1.is_ok());
        let mut over = plain.clone();
        over.exports[0].columns = [("id".to_string(), "int64".to_string())].into();
        let mut planned = plan_run(
            crate::engines::ENGINES,
            &over,
            dir,
            None,
            None,
            PlanFlags::default(),
            false,
        )
        .unwrap();
        let err = planned
            .remove(0)
            .1
            .err()
            .expect("an override is not a pass");
        crate::error::assert_coded(&err, "RIVET_SOURCE_CONNECT_FAILED", 2);
        assert!(format!("{err:#}").contains("127.0.0.1"), "{err:#}");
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

    fn declared_text_plan(column: &str) -> ResolvedRunPlan {
        let mut plan = crate::plan::test_support::test_plan();
        plan.column_overrides = [(column.to_string(), crate::types::RivetType::String)].into();
        plan
    }

    fn connect_to(
        native: &str,
        rivet_type: crate::types::RivetType,
    ) -> impl FnOnce(&crate::config::SourceConfig) -> Result<Box<dyn Source>> + '_ {
        move |_| {
            let column = crate::types::SourceColumn::simple("d", native, true);
            let mapping = crate::types::TypeMapping::from_source(&column, rivet_type);
            Ok(Box::new(probing(vec![mapping])))
        }
    }

    fn stream_leg(config: &Config) -> ExportConfig {
        let mut export = config.exports[0].clone();
        export.snapshot_parent = Some("parent".into());
        export
    }

    /// A CDC baseline leg declaring text over a PostgreSQL date is refused by code with the column, the native type and the remedy.
    #[test]
    fn a_baseline_leg_declaring_text_over_a_postgres_date_is_refused_with_the_remedy() {
        let config = one_export_config("postgres", "");
        let err = refuse_text_the_stream_renders_otherwise(
            crate::engines::ENGINES,
            &config,
            &stream_leg(&config),
            &declared_text_plan("d"),
            None,
            connect_to("date", crate::types::RivetType::Date),
        )
        .expect_err("a server-rendered date declared text");
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
        );
        let text = format!("{err:#}");
        assert!(
            text.contains("export 'parent': column 'd' is declared text over a `date` column"),
            "{text}"
        );
        assert!(
            text.contains("no row was delivered. Remove `d` from `columns:`"),
            "{text}"
        );
    }

    fn run(
        config: &Config,
        export: &ExportConfig,
        plan: &ResolvedRunPlan,
        connect: impl FnOnce(&crate::config::SourceConfig) -> Result<Box<dyn Source>>,
    ) -> Result<()> {
        refuse_text_the_stream_renders_otherwise(
            crate::engines::ENGINES,
            config,
            export,
            plan,
            None,
            connect,
        )
    }

    /// A source whose catalog describe fails with a connection string in the error.
    fn describe_fails() -> ScriptedSource {
        ScriptedSource::over(
            ScriptedCatalog::default()
                .mapping_fails("describe refused at postgres://u:describe_pw@127.0.0.1:1/db"),
        )
        .exports_nothing()
    }

    /// A one-shot source connector the test hands the guard in place of the real connect.
    type ConnectFn = Box<dyn FnOnce(&crate::config::SourceConfig) -> Result<Box<dyn Source>>>;

    /// A stream leg of `config` that names `parent` as its snapshot parent.
    fn named_leg(config: &Config, parent: &str) -> ExportConfig {
        let mut export = stream_leg(config);
        export.snapshot_parent = Some(parent.into());
        export
    }

    /// The captured WARN lines that mention the export `parent`.
    fn warnings_of(parent: &str) -> Vec<String> {
        crate::test_stub::warn_log::install_warn_capture();
        crate::test_stub::warn_log::captured_warnings_mentioning(&format!("export '{parent}'"))
    }

    /// A connector that always fails with a password-bearing URL in its message.
    fn unreachable(_: &crate::config::SourceConfig) -> Result<Box<dyn Source>> {
        test_bail!("connect refused at postgres://u:connect_pw@127.0.0.1:1/db")
    }

    /// A baseline leg whose source cannot be reached is not refused by the text guard and draws one warning naming the export, the step, the masked cause and that the check did not run, without claiming admission.
    #[test]
    fn an_unreachable_source_leaves_the_text_guard_with_one_masked_warning() {
        crate::test_stub::warn_log::install_warn_capture();
        let pg = one_export_config("postgres", "");
        let leg = named_leg(&pg, "warn_connect");
        assert!(run(&pg, &leg, &declared_text_plan("d"), unreachable).is_ok());
        let said = warnings_of("warn_connect");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].contains("the check of its `columns:` text declarations against the source did not run, the connect failed: connect refused at"),
            "{said:?}"
        );
        assert!(!said[0].contains("admitted"), "{said:?}");
        assert!(!said[0].contains("connect_pw"), "{said:?}");
    }

    /// A catalog describe that fails is not refused by the text guard and draws one warning naming the describe step and masking the cause.
    #[test]
    fn a_failed_describe_leaves_the_text_guard_with_one_masked_warning() {
        crate::test_stub::warn_log::install_warn_capture();
        let pg = one_export_config("postgres", "");
        let leg = named_leg(&pg, "warn_describe");
        let admitted = run(&pg, &leg, &declared_text_plan("d"), |_| {
            Ok(Box::new(describe_fails()))
        });
        assert!(admitted.is_ok());
        let said = warnings_of("warn_describe");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].contains("did not run, the describe failed: describe refused at"),
            "{said:?}"
        );
        assert!(!said[0].contains("describe_pw"), "{said:?}");
    }

    /// The connection the caller already holds answers the check, so no second connection is opened, and a failure on it warns the same way.
    #[test]
    fn the_callers_probe_answers_the_check_without_a_second_connection() {
        crate::test_stub::warn_log::install_warn_capture();
        let pg = one_export_config("postgres", "");
        let column = crate::types::SourceColumn::simple("d", "date", true);
        let mapping =
            crate::types::TypeMapping::from_source(&column, crate::types::RivetType::Date);
        let mut probe = probing(vec![mapping]);
        let err = refuse_text_the_stream_renders_otherwise(
            crate::engines::ENGINES,
            &pg,
            &named_leg(&pg, "probe_refuses"),
            &declared_text_plan("d"),
            Some(&mut probe),
            |_| panic!("a held probe must not open a second connection"),
        )
        .expect_err("a date declared text, read on the held probe");
        assert!(format!("{err:#}").contains("export 'probe_refuses': column 'd'"));
        let admitted = refuse_text_the_stream_renders_otherwise(
            crate::engines::ENGINES,
            &pg,
            &named_leg(&pg, "probe_warns"),
            &declared_text_plan("d"),
            Some(&mut describe_fails()),
            |_| panic!("a held probe must not open a second connection"),
        );
        assert!(admitted.is_ok());
        let said = warnings_of("probe_warns");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("the describe failed"), "{said:?}");
    }

    /// A scripted source whose describe returns one nullable `date` column named `d`.
    fn date_probe() -> ScriptedSource {
        let column = crate::types::SourceColumn::simple("d", "date", true);
        probing(vec![crate::types::TypeMapping::from_source(
            &column,
            crate::types::RivetType::Date,
        )])
    }

    /// A PostgreSQL config whose column `d` is declared `string`, and its baseline leg under `parent`.
    fn declared_text_leg(parent: &str) -> (Config, ExportConfig) {
        let mut config = one_export_config("postgres", "");
        config.exports[0].columns = [("d".to_string(), "string".to_string())].into();
        let leg = named_leg(&config, parent);
        (config, leg)
    }

    /// The caller's probe reaches the text guard through the batch plan: a date declared text is refused on it, with no second connection to fall back on.
    #[test]
    fn the_batch_plan_hands_its_probe_to_the_text_guard() {
        let (config, leg) = declared_text_leg("planned_probe");
        let err = plan_batch_export(
            crate::engines::ENGINES,
            Some(&mut date_probe()),
            &config,
            &leg,
            Path::new("."),
            PlanFlags::default(),
            None,
        )
        .err()
        .expect("a date declared text, read on the probe the plan holds");
        crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
        assert!(
            format!("{err:#}").contains("export 'planned_probe': column 'd'"),
            "{err:#}"
        );
    }

    /// The library seam `plan_and_admit` (not the `check`, `doctor` or `run` commands) raises the connect refusal for an unreachable baseline leg with an override, and the guard's warning beside it does not call the leg admitted.
    #[test]
    fn an_unreachable_postgres_baseline_leg_warns_unchecked_and_plan_and_admit_refuses_the_connect()
    {
        crate::test_stub::warn_log::install_warn_capture();
        let (config, leg) = declared_text_leg("agree_unreachable");
        let mut src = crate::engines::ENGINES
            .create_source(&config.source)
            .map_err(|e| format!("{e:#}"));
        assert!(src.is_err(), "the fixture source must be unreachable");
        let err = plan_and_admit(
            Probe {
                engines: crate::engines::ENGINES,
                src: &mut src,
            },
            None,
            &config,
            &leg,
            Path::new("."),
            PlanFlags::default(),
            None,
        )
        .err()
        .expect("an override on an unreachable source is not a pass");
        crate::error::assert_coded(&err, "RIVET_SOURCE_CONNECT_FAILED", 2);
        assert!(format!("{err:#}").contains("was not admitted"), "{err:#}");
        let said = warnings_of("agree_unreachable");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("the connect failed"), "{said:?}");
        assert!(said[0].contains("did not run"), "{said:?}");
        assert!(!said[0].contains("admitted"), "{said:?}");
    }

    /// An unreachable PostgreSQL baseline leg declaring only a non-text override is still refused as not admitted, and draws no text-check warning.
    #[test]
    fn an_unreachable_postgres_baseline_leg_with_an_int_override_is_refused_without_a_warning() {
        crate::test_stub::warn_log::install_warn_capture();
        let mut config = one_export_config("postgres", "");
        config.exports[0].columns = [("id".to_string(), "int64".to_string())].into();
        let leg = named_leg(&config, "agree_int_only");
        let mut src = crate::engines::ENGINES
            .create_source(&config.source)
            .map_err(|e| format!("{e:#}"));
        assert!(src.is_err(), "the fixture source must be unreachable");
        let err = plan_and_admit(
            Probe {
                engines: crate::engines::ENGINES,
                src: &mut src,
            },
            None,
            &config,
            &leg,
            Path::new("."),
            PlanFlags::default(),
            None,
        )
        .err()
        .expect("an override on an unreachable source is not a pass");
        crate::error::assert_coded(&err, "RIVET_SOURCE_CONNECT_FAILED", 2);
        assert!(format!("{err:#}").contains("was not admitted"), "{err:#}");
        let said = warnings_of("agree_int_only");
        assert!(said.is_empty(), "{said:?}");
    }

    /// Where the check has nothing to read or no text to check, or reads and finds nothing, an unreachable source and a clean read stay silent.
    #[test]
    fn the_inputs_next_to_an_unchecked_leg_stay_silent() {
        crate::test_stub::warn_log::install_warn_capture();
        let pg = one_export_config("postgres", "");
        let mysql = one_export_config("mysql", "");
        let mut int_only = crate::plan::test_support::test_plan();
        int_only.column_overrides = [("d".to_string(), crate::types::RivetType::Int64)].into();
        let cases: [(&str, &Config, ExportConfig, ResolvedRunPlan); 6] = [
            (
                "silent_no_parent",
                &pg,
                pg.exports[0].clone(),
                declared_text_plan("d"),
            ),
            (
                "silent_no_declaration",
                &pg,
                named_leg(&pg, "silent_no_declaration"),
                crate::plan::test_support::test_plan(),
            ),
            (
                "silent_not_postgres",
                &mysql,
                named_leg(&mysql, "silent_not_postgres"),
                declared_text_plan("d"),
            ),
            (
                "silent_clean_read",
                &pg,
                named_leg(&pg, "silent_clean_read"),
                declared_text_plan("other"),
            ),
            (
                "silent_int_only",
                &pg,
                named_leg(&pg, "silent_int_only"),
                int_only,
            ),
            (
                "silent_text_over_text",
                &pg,
                named_leg(&pg, "silent_text_over_text"),
                declared_text_plan("d"),
            ),
        ];
        for (name, config, export, plan) in cases {
            let connect: ConnectFn = if name == "silent_clean_read" {
                Box::new(|_| Ok(Box::new(probing(Vec::new()))))
            } else if name == "silent_text_over_text" {
                Box::new(|_| {
                    let column = crate::types::SourceColumn::simple("d", "text", true);
                    let mapping = crate::types::TypeMapping::from_source(
                        &column,
                        crate::types::RivetType::String,
                    );
                    Ok(Box::new(probing(vec![mapping])))
                })
            } else {
                Box::new(move |_| test_bail!("connect refused for {name}"))
            };
            assert!(run(config, &export, &plan, connect).is_ok(), "{name}");
            let said = crate::test_stub::warn_log::captured_warnings_mentioning(name);
            assert!(said.is_empty(), "{name}: {said:?}");
        }
    }

    /// The same declaration is admitted where the leg is not a baseline, nothing is declared, the source is not PostgreSQL, the column is not server-rendered text or the source cannot be reached.
    #[test]
    fn the_inputs_next_to_a_refused_baseline_declaration_are_admitted() {
        let date = || connect_to("date", crate::types::RivetType::Date);
        let pg = one_export_config("postgres", "");
        assert!(
            run(&pg, &pg.exports[0], &declared_text_plan("d"), date()).is_ok(),
            "no snapshot parent"
        );
        assert!(
            run(
                &pg,
                &stream_leg(&pg),
                &crate::plan::test_support::test_plan(),
                date(),
            )
            .is_ok(),
            "no declared column"
        );
        assert!(
            run(
                &pg,
                &stream_leg(&pg),
                &declared_text_plan("d"),
                connect_to("int4", crate::types::RivetType::Int32),
            )
            .is_ok(),
            "a column the server does not render as text"
        );
        assert!(
            run(&pg, &stream_leg(&pg), &declared_text_plan("other"), date()).is_ok(),
            "a declaration over another column"
        );
        assert!(
            run(&pg, &stream_leg(&pg), &declared_text_plan("d"), |_| {
                test_bail!("unreachable")
            })
            .is_ok(),
            "an unreachable source"
        );
        let mysql = one_export_config("mysql", "");
        assert!(
            run(
                &mysql,
                &stream_leg(&mysql),
                &declared_text_plan("d"),
                date(),
            )
            .is_ok(),
            "a source that is not PostgreSQL"
        );
    }

    fn dated(native: &str) -> crate::types::TypeMapping {
        use crate::types::{RivetType, SourceColumn, TimeUnit, TypeMapping};
        TypeMapping::from_source(
            &SourceColumn::simple("v", native, true),
            RivetType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: None,
            },
        )
    }

    fn declare(ty: crate::types::RivetType) -> crate::types::ColumnOverrides {
        crate::types::ColumnOverrides::from([("v".to_string(), ty)])
    }

    /// A SQL Server CDC baseline leg that declares text over a date-time is refused by code naming the column and the type, for every date-time spelling the catalog returns.
    #[test]
    fn a_cdc_baseline_leg_declaring_text_over_a_sql_server_date_time_is_refused() {
        use crate::config::SourceType::Mssql;
        use crate::types::RivetType;
        for (native, said) in [
            ("datetime2", "`datetime2`"),
            ("datetimeoffsetn", "`datetimeoffset`"),
            ("datetimen", "`datetime or smalldatetime`"),
            ("datetime", "`datetime`"),
            ("datetime4", "`smalldatetime`"),
        ] {
            for text in [RivetType::Text, RivetType::String] {
                let err = refuse_mssql_datetime_text_declared(
                    Some("parent"),
                    crate::engines::of(Mssql).types(),
                    &[dated(native)],
                    &declare(text),
                )
                .unwrap_err();
                crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
                let said_all = format!("{err:#}");
                assert!(
                    said_all.contains(&format!(
                        "export 'parent': column 'v' is declared text over a {said} column"
                    )),
                    "{native}: {said_all}"
                );
                let want = match native {
                    "datetime2" => Some("declare `v: timestamp` instead"),
                    "datetimeoffsetn" => Some("declare `v: timestamp_tz` instead"),
                    _ => None,
                };
                assert!(
                    said_all.contains("Remove `v` from `columns:`"),
                    "{native}: {said_all}"
                );
                assert_eq!(
                    said_all.contains("1677-09-21..2262-04-11"),
                    want.is_some(),
                    "{native}: {said_all}"
                );
                if let Some(want) = want {
                    assert!(said_all.contains(want), "{native}: {said_all}");
                }
            }
        }
    }

    /// Every neighbour of that refusal is admitted: a batch export, text over a text column, a nanosecond declaration, no declaration and another source.
    #[test]
    fn a_cdc_baseline_text_refusal_admits_its_neighbours() {
        use crate::config::SourceType::{Mssql, Mysql, Postgres};
        use crate::types::{ColumnOverrides, RivetType, TimeUnit};
        let text = || declare(RivetType::Text);
        let nanos = RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: None,
        };
        let dt = || [dated("datetime2")];
        let admit = |parent: Option<&str>, st, detected: &[crate::types::TypeMapping], o| {
            refuse_mssql_datetime_text_declared(
                parent,
                crate::engines::of(st).types(),
                detected,
                &o,
            )
            .is_ok()
        };
        assert!(admit(None, Mssql, &dt(), text()), "batch export");
        assert!(
            admit(Some("p"), Mssql, &dt(), declare(nanos)),
            "timestamp_ns"
        );
        assert!(
            admit(Some("p"), Mssql, &dt(), ColumnOverrides::new()),
            "none"
        );
        assert!(
            admit(
                Some("p"),
                Mssql,
                &[crate::types::TypeMapping::from_source(
                    &crate::types::SourceColumn::simple("v", "nvarchar", true),
                    RivetType::String
                )],
                text()
            ),
            "nvarchar text"
        );
        assert!(admit(Some("p"), Postgres, &dt(), text()), "postgres");
        assert!(admit(Some("p"), Mysql, &dt(), text()), "mysql");
        assert!(admit(Some("p"), Mssql, &[], text()), "no catalog column");
        assert!(!admit(Some("p"), Mssql, &dt(), text()), "the refused pair");
    }

    /// The stream verdict reaches every CDC export whatever baseline legs it has pending, a table of a multi-table export with its baseline done included, and no batch export.
    #[test]
    fn the_stream_verdict_reaches_every_cdc_export_and_no_batch_export() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let config = Config::from_yaml(&format!(
            "source: {{ type: postgres, url: \"postgres://u:p@127.0.0.1:1/db\" }}\n\
             exports:\n\
             \x20 - name: multi\n    tables: [a, b]\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: {{ initial: snapshot, checkpoint: ./c.ckpt }}\n\
             \x20   columns: {{ v: text }}\n\
             \x20   destination: {{ type: local, path: {out:?} }}\n\
             \x20 - name: single\n    table: t\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: {{ slot: s, checkpoint: ./d.ckpt }}\n\
             \x20   destination: {{ type: local, path: {out:?} }}\n\
             \x20 - name: batch\n    table: t\n    mode: full\n    format: parquet\n\
             \x20   destination: {{ type: local, path: {out:?} }}\n"
        ))
        .unwrap();
        let marker = out.join("a/snapshot/_SUCCESS");
        std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
        std::fs::write(&marker, b"").unwrap();
        let pending: Vec<String> = super::super::cdc_job::pending_snapshot_legs(
            crate::engines::ENGINES,
            &config,
            &config.exports[0],
        )
        .unwrap()
        .into_iter()
        .map(|l| l.snapshot_label.unwrap())
        .collect();
        assert_eq!(pending, ["b"], "a's baseline is done, b's is pending");
        let seen = std::cell::RefCell::new(Vec::new());
        let verdicts = stream_verdicts(&config, |export, overrides| {
            seen.borrow_mut()
                .push((export.name.clone(), overrides.len()));
            match export.name.as_str() {
                "multi" => Err(crate::error::coded(
                    crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                    "a.v is refused".to_string(),
                )),
                _ => Ok(()),
            }
        });
        assert_eq!(
            *seen.borrow(),
            [("multi".to_string(), 1), ("single".to_string(), 0)]
        );
        let names: Vec<_> = verdicts
            .iter()
            .map(|(n, v)| (n.as_str(), v.is_ok()))
            .collect();
        assert_eq!(names, [("multi", false), ("single", true)]);
    }

    /// A source that counts the catalog reads it answers.
    fn counting(
        reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        mappings: Vec<crate::types::TypeMapping>,
    ) -> ScriptedSource {
        ScriptedSource::over(ScriptedCatalog::default().mapping_with(move |_, _| {
            reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(mappings.clone())
        }))
        .exports_nothing()
    }

    /// The wrapper reads the catalog only for a SQL Server baseline leg that declares an override, refuses on what it read, and admits with no catalog to read.
    #[test]
    fn the_cdc_baseline_guard_reads_the_catalog_only_where_it_can_refuse() {
        use crate::types::RivetType;
        let mssql = one_export_config("mssql", "");
        let pg = one_export_config("postgres", "");
        assert_eq!(mssql.source.source_type, crate::config::SourceType::Mssql);
        let mut leg = mssql.exports[0].clone();
        leg.snapshot_parent = Some("parent".into());
        let mut plan = crate::plan::test_support::test_plan();
        plan.column_overrides = declare(RivetType::Text);
        let run = |config: &Config, export: &ExportConfig, plan: &ResolvedRunPlan| {
            let reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut src = counting(std::sync::Arc::clone(&reads), vec![dated("datetime2")]);
            let out = refuse_mssql_datetime_text_in_a_cdc_baseline(
                crate::engines::ENGINES,
                Some(&mut src),
                config,
                export,
                plan,
                |_| panic!("a held probe must not open a second connection"),
            );
            (out, reads.load(std::sync::atomic::Ordering::SeqCst))
        };
        let (out, reads) = run(&mssql, &leg, &plan);
        crate::error::assert_coded(&out.unwrap_err(), "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
        assert_eq!(reads, 1);
        let (out, reads) = run(&mssql, &mssql.exports[0], &plan);
        assert!(out.is_ok() && reads == 0, "a batch export reads nothing");
        let (out, reads) = run(&pg, &leg, &plan);
        assert!(out.is_ok() && reads == 0, "another source reads nothing");
        let mut bare = plan.clone();
        bare.column_overrides.clear();
        let (out, reads) = run(&mssql, &leg, &bare);
        assert!(out.is_ok() && reads == 0, "no override reads nothing");
        assert!(
            refuse_mssql_datetime_text_in_a_cdc_baseline(
                crate::engines::ENGINES,
                None,
                &mssql,
                &leg,
                &plan,
                unreachable
            )
            .is_ok(),
            "no catalog admits"
        );
    }

    /// A SQL Server baseline leg whose catalog cannot be reached, for want of a connection or a describe, is not refused and draws one masked warning saying the check did not run.
    #[test]
    fn an_unreadable_sql_server_baseline_leg_warns_unchecked() {
        use crate::types::RivetType;
        crate::test_stub::warn_log::install_warn_capture();
        let mssql = one_export_config("mssql", "");
        let mut plan = crate::plan::test_support::test_plan();
        plan.column_overrides = declare(RivetType::Text);
        let leg = named_leg(&mssql, "mssql_no_probe");
        assert!(
            refuse_mssql_datetime_text_in_a_cdc_baseline(
                crate::engines::ENGINES,
                None,
                &mssql,
                &leg,
                &plan,
                unreachable
            )
            .is_ok()
        );
        let said = warnings_of("mssql_no_probe");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].contains("did not run, the connect failed"),
            "{said:?}"
        );
        let leg = named_leg(&mssql, "mssql_describe_fails");
        let mut held = describe_fails();
        assert!(
            refuse_mssql_datetime_text_in_a_cdc_baseline(
                crate::engines::ENGINES,
                Some(&mut held),
                &mssql,
                &leg,
                &plan,
                |_| panic!("a held probe must not open a second connection")
            )
            .is_ok()
        );
        let said = warnings_of("mssql_describe_fails");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].contains("did not run, the describe failed"),
            "{said:?}"
        );
        assert!(!said[0].contains("describe_pw"), "{said:?}");
    }

    /// A SQL Server baseline leg with no text declaration opens no connection and warns of nothing; one with it reads the catalog on a connection of its own and refuses a date-time declared text.
    #[test]
    fn a_sql_server_baseline_leg_connects_only_to_check_a_text_declaration() {
        use crate::types::{RivetType, TimeUnit};
        crate::test_stub::warn_log::install_warn_capture();
        let mssql = one_export_config("mssql", "");
        let mut plan = crate::plan::test_support::test_plan();
        plan.column_overrides = declare(RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: None,
        });
        let leg = named_leg(&mssql, "mssql_nanos_only");
        assert!(
            refuse_mssql_datetime_text_in_a_cdc_baseline(
                crate::engines::ENGINES,
                None,
                &mssql,
                &leg,
                &plan,
                |_| panic!("no text declaration opens no connection")
            )
            .is_ok()
        );
        assert!(warnings_of("mssql_nanos_only").is_empty());
        plan.column_overrides = declare(RivetType::Text);
        let err = refuse_mssql_datetime_text_in_a_cdc_baseline(
            crate::engines::ENGINES,
            None,
            &mssql,
            &named_leg(&mssql, "mssql_reconnects"),
            &plan,
            |_| Ok(Box::new(probing(vec![dated("datetime2")]))),
        )
        .expect_err("a datetime2 declared text, read on a connection of the guard's own");
        crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
    }

    /// `check` and `doctor` ask a stream-only CDC export the prerequisites `run` asks; a source that asks none adds no verdict.
    #[test]
    fn a_stream_only_cdc_export_is_asked_the_runs_prerequisites() {
        let cdc_config = |source_type: &str| {
            let url = if source_type == "mongo" {
                "mongodb://u:p@127.0.0.1:1/db?serverSelectionTimeoutMS=100".to_string()
            } else {
                format!("{source_type}://u:p@127.0.0.1:1/db")
            };
            Config::from_yaml(&format!(
                "source: {{ type: {source_type}, url: \"{url}\" }}\n\
                 exports:\n  - name: e\n    table: t\n    mode: cdc\n    format: parquet\n\
                 \x20   cdc: {{ checkpoint: ./t.ckpt, capture_instance: dbo_t }}\n\
                 \x20   destination: {{ type: local, path: ./out }}\n"
            ))
            .expect("the fixture config loads")
        };
        let plan = |config: &Config, baseline: bool| {
            plan_run(
                crate::engines::ENGINES,
                config,
                Path::new("."),
                None,
                None,
                PlanFlags::default(),
                baseline,
            )
            .expect("the selection resolves")
        };
        for source_type in ["postgres", "mysql", "mssql"] {
            let config = cdc_config(source_type);
            let asked = plan(&config, true);
            assert_eq!(asked.len(), 1, "{source_type}: {}", asked.len());
            assert_eq!(asked[0].0, "e");
            let said = format!(
                "{:#}",
                asked[0]
                    .1
                    .as_ref()
                    .err()
                    .expect("the source is unreachable")
            );
            assert!(said.contains("127.0.0.1"), "{source_type}: {said}");
            assert!(
                plan(&config, false).is_empty(),
                "{source_type}: plan reads no CDC export"
            );
        }
        assert!(plan(&cdc_config("mongo"), true).is_empty());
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
    fn verdict_of_orders(config: &Config, dir: &Path) -> Result<PlannedExport> {
        let engines = crate::engines::ENGINES;
        let mut planned = plan_run(
            engines,
            config,
            dir,
            None,
            None,
            PlanFlags::default(),
            false,
        )
        .unwrap();
        assert_eq!(planned.len(), 1);
        planned.remove(0).1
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
        let key = crate::plan::build_plan(crate::engines::of, &wrote, &wrote.exports[0], dir, None)
            .unwrap()
            .progress_key();
        state.update_with_column(&key, "10").unwrap();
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
        state.update_legacy("orders", "10").unwrap();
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
        let key =
            crate::plan::build_plan(crate::engines::of, &config, &config.exports[0], dir, None)
                .unwrap()
                .progress_key();
        state.claim(key).unwrap();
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
