//! Subcommand dispatch: route parsed [`Cli`] commands into pipeline / init / preflight entry points.

use anyhow::OrCode as _;
use clap::CommandFactory;

use crate::cli::args::{
    CdcArgs, Cli, Commands, InitArgs, PlanFormat, ReconcileFormat, SchemaKind, StateAction,
    ValidateFormat,
};
use crate::cli::params::{parse_params, resolve_init_source};
use crate::cli::roles;
use crate::cli::validate::validate_cli;
use crate::config::Config;
use crate::engines::ENGINES;
use crate::error::Result;
use crate::state::CommandState;
use crate::targets::{ASSEMBLY, WAREHOUSES};
use crate::{init, load, pipeline, preflight};

/// Does a `rivet cdc` run stop at the OPEN-TIME snapshot, or tail forever?
fn cdc_until_current(stream: bool) -> bool {
    !stream
}

/// Validate a `--export <name>` selection against the loaded config and, on a miss, bail with the sorted list of declared export names.
fn check_export_selection(config: &Config, export: Option<&str>) -> Result<()> {
    let Some(name) = export else { return Ok(()) };
    if config.exports.iter().any(|e| e.name == name) {
        return Ok(());
    }
    let mut known: Vec<&str> = config.exports.iter().map(|e| e.name.as_str()).collect();
    known.sort_unstable();
    crate::rivet_bail!(
        crate::error::codes::CLI_EXPORT_UNKNOWN,
        "export '{}' not found in config.\n  Known exports: {}\n  Hint: check the spelling against the names above.",
        name,
        if known.is_empty() {
            "(none defined)".to_string()
        } else {
            known.join(", ")
        },
    );
}

/// The Azure destination of `rivet init`, when `--azure-container` was given (clap requires the account with it).
fn azure_target(
    container: Option<String>,
    account: Option<String>,
    endpoint: Option<String>,
) -> Option<init::InitAzureTarget> {
    Some(init::InitAzureTarget {
        container: container?,
        account: account.unwrap_or_default(),
        endpoint,
    })
}

/// Where a `rivet load` / `rivet compact` sends its result document.
fn load_report(json: bool, summary_output: Option<String>) -> load::result::Report {
    load::result::Report {
        json,
        summary_output: summary_output.map(std::path::PathBuf::from),
    }
}

/// What `run` would plan for each batch export and the stream of each CDC export of `config`, as the verdicts `doctor` reports.
fn doctor_run_plan(
    config: &crate::config::Config,
    config_path: &str,
) -> Result<Vec<(String, Result<()>)>> {
    let dir = std::path::Path::new(config_path)
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."));
    let mut verdicts: Vec<(String, Result<()>)> = crate::pipeline::planning::plan_run(
        ASSEMBLY,
        config,
        &CommandState::of(config_path),
        None,
        None,
        crate::pipeline::planning::PlanFlags::default(),
        true,
    )?
    .into_iter()
    .map(|(name, verdict)| (name, verdict.map(|_| ())))
    .collect();
    verdicts.extend(crate::pipeline::planning::stream_verdicts(
        config,
        |export, overrides| {
            crate::preflight::type_report::refuse_override_wire_mismatch(
                config,
                export,
                overrides,
                dir,
                None,
                &crate::source::engine_interface::NothingKept,
            )
        },
    ));
    Ok(verdicts)
}

/// Validate and execute the parsed CLI.
pub fn dispatch(cli: Cli) -> Result<()> {
    validate_cli(&cli.command)?;
    log::debug!("rivet {}", cli.command.leaf().path());
    if cli.no_notify {
        crate::notify::silence();
    }
    match cli.command {
        Commands::Run(args) => dispatch_run(args),
        Commands::Check {
            config,
            export,
            params,
            type_report,
            strict,
            json,
            target,
        } => dispatch_check(config, export, params, type_report, strict, json, target),
        Commands::Doctor { config, json } => preflight::doctor(&config, json, &doctor_run_plan),
        Commands::Cdc(args) => dispatch_cdc(args),
        Commands::Load {
            config,
            run_id,
            rebuild_changelog,
            pool,
            export,
            table,
            json,
            summary_output,
        } => dispatch_load(
            config,
            run_id,
            rebuild_changelog,
            pool,
            load::plan::Selection { export, table },
            load_report(json, summary_output),
        ),
        Commands::Compact {
            config,
            run_id,
            pool,
            export,
            table,
            json,
            summary_output,
        } => {
            let state = CommandState::of(&config);
            let args = load::compact::CompactArgs {
                config,
                run_id,
                pool,
                selection: load::plan::Selection { export, table },
                report: load_report(json, summary_output),
                targets: crate::targets::targets(),
            };
            load::compact::run_compacts(args, &state)
        }
        Commands::Init(args) => dispatch_init(args),
        Commands::Plan(args) => dispatch_plan(args),
        Commands::Apply {
            plan_file,
            parallel_export_processes,
            resume,
            force,
            pool,
            split,
            summary_output,
            json,
        } => pipeline::run_apply_command(
            (&plan_file, CommandState::of),
            pipeline::RunOptions::apply(ASSEMBLY, force, resume),
            parallel_export_processes,
            pool,
            split,
            summary_output.as_deref().map(std::path::Path::new),
            json,
        ),
        Commands::Validate(args) => dispatch_validate(args),
        Commands::Reconcile {
            config,
            export,
            format,
            output,
            params,
        } => dispatch_reconcile(config, export, format, output, params),
        Commands::Repair(args) => dispatch_repair(args),
        Commands::Completions { shell } => dispatch_completions(shell),
        Commands::Metrics {
            config,
            export,
            last,
            json,
        } => pipeline::show_metrics(&CommandState::of(&config), export.as_deref(), last, json),
        Commands::Journal {
            config,
            export,
            last,
            run_id,
        } => pipeline::show_journal(&CommandState::of(&config), &export, last, run_id.as_deref()),
        Commands::Schema { what } => dispatch_schema(what),
        Commands::State { action } => dispatch_state(action),
    }
}

/// `rivet completions`: the shell's completion script on stdout.
/// `rivet load` with the bin's target and engine assembly (ADR-0044 Rule 7).
fn dispatch_load(
    config: String,
    run_id: Option<String>,
    rebuild_changelog: bool,
    pool: Option<usize>,
    selection: load::plan::Selection,
    report: load::result::Report,
) -> Result<()> {
    let state = CommandState::of(&config);
    let args = load::orchestrate::LoadArgs {
        config,
        run_id,
        rebuild_changelog,
        pool,
        selection,
        report,
        targets: crate::targets::targets(),
        engines: crate::engines::of,
    };
    load::orchestrate::run_loads(args, &state)
}

fn dispatch_completions(shell: clap_complete::Shell) -> Result<()> {
    clap_complete::generate(
        shell,
        &mut Cli::command(),
        "rivet",
        &mut rivet_core::facade::console::stdout(),
    );
    Ok(())
}

fn dispatch_schema(what: SchemaKind) -> Result<()> {
    match what {
        SchemaKind::Config => {
            let schema = crate::config::generate_config_schema_pretty()?;
            print!("{schema}");
            Ok(())
        }
        SchemaKind::Cli { json } => {
            print!("{}", roles::schema_cli_text(json));
            Ok(())
        }
        SchemaKind::Errors => {
            print!("{}", crate::error::codes_markdown());
            Ok(())
        }
    }
}

/// `rivet cdc`: build the engine's change stream via `create_change_stream` (dispatch by URL scheme), then either emit NDJSON (default) or, with `--output`, write typed Parquet/CSV files through the commit seam.
/// The file format `rivet cdc --format` names.
fn cdc_file_format(name: &str) -> Result<crate::config::FormatType> {
    match name {
        "parquet" => Ok(crate::config::FormatType::Parquet),
        "csv" => Ok(crate::config::FormatType::Csv),
        other => crate::rivet_bail!(
            crate::error::codes::CLI_VALUE_INVALID,
            "--format must be 'parquet' or 'csv', got {other:?}"
        ),
    }
}

fn dispatch_cdc(a: CdcArgs) -> Result<()> {
    let rollover = seeded!(
        "cdc-rollover-flag-unrouted",
        a.rollover,
        crate::config::quantity::Knob::ROLLOVER.cli_count("--rollover", a.rollover)?
    );
    let (url, _prov) = resolve_init_source(a.source, a.source_env, a.source_file)?;
    let ckpt = a.checkpoint.map(std::path::PathBuf::from);
    if let Some(c) = ckpt
        .as_ref()
        .filter(|_| seeded!("rivet-cdc-skips-the-checkpoint-claim", false, true))
    {
        let me = crate::source::cdc::checkpoint_identity::CheckpointOwner::command();
        crate::source::cdc::checkpoint_identity::claim_checkpoint(c, &me)?;
    }
    use crate::source::cdc::{CdcOpts, DrainMode};
    let source_type = crate::source::cdc::source_type_from_url(url.expose())?;
    let cdc_cfg = crate::source::cdc::CdcConfig {
        url: url.clone(),
        checkpoint: ckpt.clone(),
        config_dir: std::path::PathBuf::from("."),
        drain: DrainMode::from_until_current(cdc_until_current(a.stream)),
        tls: None,
        opts: CdcOpts {
            server_id: a.server_id,
            slot: a.slot,
            publication: None,
            capture_instance: a.capture_instance,
            engine: source_type,
            mongo: None,
            configured_tables: a.table.clone(),
            keyed_tables: Vec::new(),
            resolved_grants: None,
            declared_text: crate::source::cdc::DeclaredText::default(),
            export_args: None,
            position: None,
        },
    };
    let Some(dir) = a.output else {
        let mut stream = crate::source::cdc::create_change_stream(
            crate::engines::of(cdc_cfg.opts.engine),
            &cdc_cfg,
            &crate::source::engine_interface::NothingKept,
            crate::source::cdc::PeekBound::Unbounded,
        )?;
        return crate::source::cdc::run(stream.as_mut(), ckpt, a.table, a.max_events);
    };

    let tbl = match a.table.as_slice() {
        [t] => t.clone(),
        _ => crate::rivet_bail!(
            crate::error::codes::CLI_OPTION_UNSUPPORTED,
            "rivet cdc --output requires exactly one --table (its schema is resolved from the source)"
        ),
    };
    let format = cdc_file_format(&a.format)?;
    let dest = crate::destination::create_destination(&crate::config::DestinationConfig {
        destination_type: crate::config::DestinationType::Local,
        path: Some(dir.clone()),
        ..Default::default()
    })?;
    let now = chrono::Utc::now().to_rfc3339();
    let __cdc_read_bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    crate::pipeline::cdc::run_capture(
        ENGINES,
        crate::pipeline::cdc::CdcCapture {
            export_name: a.table.join("+"),
            cdc_cfg,
            kept: &crate::source::engine_interface::NothingKept,
            outputs: vec![crate::pipeline::cdc::CaptureOutput {
                table: tbl,
                dest: dest.as_ref(),
                dest_uri: dir,
                overrides: crate::types::ColumnOverrides::new(),
                partition: None,
                partition_guard: None,
                key: None,
                row_hash: crate::config::RowHash::All(false),
            }],
            overrides: crate::types::ColumnOverrides::new(),
            format,
            max_events: a.max_events,
            rollover,
            rollover_memory_bytes: crate::pipeline::cdc_job::cdc_rollover_memory_bytes(None),
            run_id: now.clone(),
            started_at: now,
            state: None,
            schema_gate: None,
            refused_open: None,
            policy: crate::types::policy::TypePolicy::warn_only(),
            meta: crate::pipeline::cdc::CaptureMeta::Open(crate::engines::of(source_type)),
            hold: crate::pipeline::cdc::Hold::FREE,
        },
        &__cdc_read_bytes,
    )
    .1
}

fn dispatch_run(args: crate::cli::args::RunArgs) -> Result<()> {
    let crate::cli::args::RunArgs {
        config,
        export,
        validate,
        reconcile,
        resume,
        force,
        parallel_exports,
        parallel_export_processes,
        summary_output,
        json,
        params,
        strict,
    } = args;
    let p = parse_params(&params)?;
    let p = if p.is_empty() { None } else { Some(p) };
    if let Some(name) = export.as_deref() {
        check_export_selection(&Config::load_with_params(&config, p.as_ref())?, Some(name))?;
    }
    let summary_output_path = summary_output.as_ref().map(std::path::PathBuf::from);
    let mut asked = pipeline::RunOptions::apply(ASSEMBLY, force, resume);
    asked.validate = validate;
    asked.reconcile = reconcile;
    asked.params = p.as_ref();
    asked.strict = strict;
    pipeline::run(
        &mut CommandState::of(&config),
        export.as_deref(),
        asked,
        (parallel_exports, parallel_export_processes),
        (summary_output_path.as_deref(), json),
    )
}

fn dispatch_check(
    config: String,
    export: Option<String>,
    params: Vec<String>,
    type_report: bool,
    strict: bool,
    json: bool,
    target: Option<String>,
) -> Result<()> {
    let p = parse_params(&params)?;
    let p = if p.is_empty() { None } else { Some(p) };
    let tgt = target.as_deref().map(parse_cli_target).transpose()?;
    if let Some(name) = export.as_deref() {
        check_export_selection(&Config::load_with_params(&config, p.as_ref())?, Some(name))?;
    }
    let sessions = crate::pipeline::sessions::RunSessions::of_questions(ASSEMBLY);
    let state = CommandState::of(&config);
    let plans = batch_plans(&sessions, &state, export.as_deref(), p.as_ref(), strict)?;
    let checked = preflight::check(
        &state,
        export.as_deref(),
        p.as_ref(),
        type_report || json || strict || tgt.is_some(),
        strict,
        json,
        tgt,
        &planned_strategies(&plans),
        crate::targets::admit_load_shape,
        &sessions,
    );
    drop(sessions);
    drop(state);
    let type_clean = match checked {
        Ok(clean) => clean,
        Err(probe) => {
            let (stop, beside) = stop_of(probe, plans);
            if let Some(found) = beside {
                log::warn!("check: {found}");
            }
            return Err(stop);
        }
    };
    let cfg = Config::load_with_params(&config, p.as_ref())?;
    let declared = crate::config::declared_exports(&cfg, export.as_deref())?;
    crate::load::probe_load_target(&cfg, &declared, &crate::targets::targets())?;
    if let Some(note) =
        crate::error::values_unread_note(crate::config::any_declares_columns(&declared))
    {
        eprintln!("{note}");
    }
    let unvalidatable = warn_unvalidatable_exports(&declared);
    report_plan_compatibility(plans, json)?;
    refuse_after_errors(crate::redact::errors_logged())?;
    if let Some(hint) = closing_hint(type_clean, json, &config, unvalidatable) {
        println!("{hint}");
    }
    Ok(())
}

/// Warns of each export a validation would refuse, and says whether any was warned of.
fn warn_unvalidatable_exports(exports: &[crate::config::ExportConfig]) -> bool {
    let mut warned = false;
    for e in exports {
        if e.verify.unmeetable_on(e.destination.destination_type) {
            log::warn!(
                "export '{}': `verify: content` can never be met on a `{}` destination, so \
                 `rivet run --validate` / `--reconcile` and `rivet validate` refuse it \
                 (RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE); set `verify: size` to validate it",
                e.name,
                e.destination.destination_type.label()
            );
            warned = true;
        }
    }
    warned
}

/// The closing line of a text-mode `check` that ended clean; any other ends without one.
fn closing_hint(clean: bool, json: bool, config: &str, unvalidatable: bool) -> Option<String> {
    (clean && !json).then(|| next_run_hint(config, unvalidatable))
}

/// The closing line of a clean `check`, which offers `--validate` only when no export would refuse it.
fn next_run_hint(config: &str, unvalidatable: bool) -> String {
    if unvalidatable {
        return format!("Looks good. Next: rivet run -c {config}   # export");
    }
    format!("Looks good. Next: rivet run -c {config} --validate   # export, then verify row counts")
}

/// `check`'s refusal to call a config ready after it logged `errors` ERROR lines.
fn refuse_after_errors(errors: usize) -> Result<()> {
    if errors > 0 {
        crate::rivet_bail!(
            crate::error::codes::CLI_CHECK_REPORTED_ERRORS,
            "`rivet check` logged {errors} ERROR line(s) above; the config is not ready to run"
        );
    }
    Ok(())
}

#[cfg(test)]
mod check_error_tests {
    use crate::cli::dispatch;

    #[test]
    fn check_refuses_after_one_error_line_and_not_before() {
        dispatch::refuse_after_errors(0).unwrap();
        let err = dispatch::refuse_after_errors(1).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_CLI_CHECK_REPORTED_ERRORS")
        );
    }
}

/// One selected batch export as `rivet run` plans it, or the refusal `run` would raise.
type BatchPlan = (String, Result<crate::pipeline::planning::AdmittedExport>);

/// Every selected batch export planned by the function `run` executes, `--strict` as given.
fn batch_plans(
    sessions: &crate::pipeline::sessions::RunSessions,
    state: &CommandState,
    export_name: Option<&str>,
    params: Option<&std::collections::BTreeMap<String, String>>,
    strict: bool,
) -> Result<Vec<BatchPlan>> {
    let config = Config::load_with_params(state.config_path(), params)?;
    crate::pipeline::planning::plan_run_over(
        sessions,
        &config,
        state,
        export_name,
        params,
        check_plan_flags(strict),
        true,
    )
}

/// The run-only switches `check` plans with: `--strict` as given, the rest off.
fn check_plan_flags(strict: bool) -> crate::pipeline::planning::PlanFlags {
    crate::pipeline::planning::PlanFlags {
        strict,
        ..Default::default()
    }
}

/// The `--target` of `rivet check`, refused by code when it names no warehouse rivet types for.
fn parse_cli_target(s: &str) -> Result<crate::types::target::ExportTarget> {
    crate::types::target::ExportTarget::parse(s).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_TARGET_UNKNOWN,
            format!("unknown target '{s}' (expected: bigquery, duckdb, snowflake)"),
        )
    })
}

/// The strategy of each export name whose every plan built, for the preflight to describe and to skip probing.
fn planned_strategies(plans: &[BatchPlan]) -> preflight::PlannedStrategies {
    let refused: std::collections::HashSet<&str> = plans
        .iter()
        .filter(|(_, plan)| plan.is_err())
        .map(|(name, _)| name.as_str())
        .collect();
    plans
        .iter()
        .filter(|(name, _)| {
            seeded!(
                "check-plans-a-name-a-refused-plan-shares",
                true,
                !refused.contains(name.as_str())
            )
        })
        .filter_map(|(name, plan)| {
            Some((
                name.clone(),
                plan.as_ref().ok()?.planned.plan.strategy.clone(),
            ))
        })
        .collect()
}

/// The text-mode lines for each plan's refusal or diagnostics (none under `--json`), and the first refusal `run` would raise.
fn plan_report(plans: Vec<BatchPlan>, json_output: bool) -> (Vec<String>, Option<anyhow::Error>) {
    let mut lines = Vec::new();
    let mut refused: Option<anyhow::Error> = None;
    for (name, plan) in plans {
        let planned = match plan {
            Ok(admitted) => admitted.planned,
            Err(e) => {
                if !json_output {
                    lines.push(format!("Rejected: export '{name}': {e:#}"));
                }
                refused.get_or_insert(e);
                continue;
            }
        };
        if json_output {
            continue;
        }
        for d in planned.diags {
            let line = format!("[{}] {}", d.rule, d.message);
            lines.push(match d.level {
                crate::plan::DiagnosticLevel::Rejected => format!("Rejected: {line}"),
                crate::plan::DiagnosticLevel::Warning => format!("Warning: {line}"),
                crate::plan::DiagnosticLevel::Degraded => format!("Degraded: {line}"),
            });
        }
    }
    (lines, refused)
}

/// What `check` ends with when its `probe` failed: the first coded refusal `run` would raise over `plans`, with the probe's own words where the refusal does not hold them, else the probe.
fn stop_of(probe: anyhow::Error, plans: Vec<BatchPlan>) -> (anyhow::Error, Option<String>) {
    let refused = plans
        .into_iter()
        .find_map(|(_, plan)| plan.err())
        .filter(|refusal| crate::error::named_code(refusal).is_some())
        .filter(|_| seeded!("check-probe-hides-the-refusal", false, true));
    let Some(refusal) = refused else {
        return (probe, None);
    };
    let (found, stop) = (format!("{probe:#}"), format!("{refusal:#}"));
    let beside = (!stop.contains(&found)).then_some(found);
    (refusal, beside)
}

/// Print each plan's diagnostics (text mode) and refuse with the first refusal `run` would raise, under `--json` too.
fn report_plan_compatibility(plans: Vec<BatchPlan>, json_output: bool) -> Result<()> {
    let (lines, refused) = plan_report(plans, json_output);
    for line in lines {
        println!("{line}");
    }
    refused.map_or(Ok(()), Err)
}

/// The `rivet init --snowflake-*` flags as clap parsed them.
struct InitSnowflakeFlags {
    account: Option<String>,
    user: Option<String>,
    private_key_path: Option<String>,
    role: Option<String>,
    warehouse: Option<String>,
    database: Option<String>,
    schema: Option<String>,
    storage_integration: Option<String>,
}

impl InitSnowflakeFlags {
    /// The flags of the Snowflake target to scaffold: every required one with its value, or none.
    fn named(self) -> Result<Vec<(&'static str, String)>> {
        let given = [
            &self.account,
            &self.user,
            &self.private_key_path,
            &self.warehouse,
            &self.database,
            &self.schema,
            &self.storage_integration,
        ];
        if given.iter().all(|v| v.is_none()) {
            return Ok(Vec::new());
        }
        let role = self.role;
        let required = [
            ("--snowflake-account", self.account),
            ("--snowflake-user", self.user),
            ("--snowflake-private-key-path", self.private_key_path),
            ("--snowflake-warehouse", self.warehouse),
            ("--snowflake-database", self.database),
            ("--snowflake-schema", self.schema),
            ("--snowflake-storage-integration", self.storage_integration),
        ];
        let mut named = required
            .into_iter()
            .map(|(flag, value)| Ok((flag, Self::required(flag, value)?)))
            .collect::<Result<Vec<_>>>()?;
        if role.as_deref().is_some_and(|r| r.trim().is_empty()) {
            crate::rivet_bail!(
                crate::error::codes::CLI_VALUE_INVALID,
                "--snowflake-role is empty: leave the flag out to use the user's default role"
            );
        }
        named.extend(role.map(|role| ("--snowflake-role", role)));
        Ok(named)
    }

    /// The value of a flag a Snowflake target cannot do without.
    fn required(flag: &str, value: Option<String>) -> Result<String> {
        match value {
            Some(v) if !v.trim().is_empty() => Ok(v),
            Some(_) => crate::rivet_bail!(
                crate::error::codes::CLI_VALUE_INVALID,
                "{flag} is empty: a Snowflake `load:` block needs a value for every \
                 --snowflake-* flag"
            ),
            None => crate::rivet_bail!(
                crate::error::codes::CLI_OPTION_UNSUPPORTED,
                "{flag} is missing: a Snowflake `load:` block needs all of \
                 --snowflake-account, --snowflake-user, --snowflake-private-key-path, \
                 --snowflake-warehouse, --snowflake-database, --snowflake-schema and \
                 --snowflake-storage-integration"
            ),
        }
    }
}

/// `rivet init`: read the source and write the scaffold.
fn dispatch_init(a: InitArgs) -> Result<()> {
    if let Some(m) = a.mode.as_deref()
        && !matches!(
            m,
            "full" | "incremental" | "chunked" | "time_window" | "cdc"
        )
    {
        crate::rivet_bail!(
            crate::error::codes::CLI_VALUE_INVALID,
            "--mode must be one of: full, incremental, chunked, time_window, cdc (got {m:?})"
        );
    }
    let fmt = if a.discover {
        init::InitFormat::DiscoveryJson
    } else {
        init::InitFormat::Yaml
    };
    let (source_url, provenance) = resolve_init_source(a.source, a.source_env, a.source_file)?;
    let snowflake = InitSnowflakeFlags {
        account: a.snowflake_account,
        user: a.snowflake_user,
        private_key_path: a.snowflake_private_key_path,
        role: a.snowflake_role,
        warehouse: a.snowflake_warehouse,
        database: a.snowflake_database,
        schema: a.snowflake_schema,
        storage_integration: a.snowflake_storage_integration,
    };
    let mut named: std::collections::HashMap<&str, crate::secret::Secret> = snowflake
        .named()?
        .into_iter()
        .map(|(flag, value)| (flag, value.into()))
        .collect();
    let others = [
        ("--bigquery-project", a.bigquery_project.map(Into::into)),
        ("--bigquery-dataset", a.bigquery_dataset.map(Into::into)),
        ("--clickhouse-url", a.clickhouse_url),
        (
            "--clickhouse-database",
            a.clickhouse_database.map(Into::into),
        ),
        ("--clickhouse-user", Some(a.clickhouse_user.into())),
    ];
    named.extend(others.into_iter().filter_map(|(flag, v)| Some((flag, v?))));
    let yaml_dest = init::InitYamlDestination {
        gcs_bucket: a.gcs_bucket,
        gcs_credentials_file: a.gcs_credentials_file,
        s3_bucket: a.s3_bucket,
        s3_region: a.s3_region,
        load: crate::targets::WAREHOUSES.draft(&|flag| named.get(flag).cloned()),
        cdc_name_stem: None,
        azure: azure_target(a.azure_container, a.azure_account, a.azure_endpoint),
    };
    let filter = init::TableFilter {
        include: a.include,
        exclude: a.exclude,
    };
    let tls_config = resolve_init_tls(a.tls, a.tls_ca)?;
    init::init(
        source_url.expose(),
        &provenance,
        init::InitScope {
            table: a.table.as_deref(),
            schema: a.schema.as_deref(),
            filter: &filter,
        },
        a.output.as_deref(),
        fmt,
        yaml_dest,
        a.mode.as_deref(),
        tls_config.as_ref(),
        crate::targets::WAREHOUSES,
    )
    .map_err(|e| {
        if e.chain().any(|c| {
            c.downcast_ref::<crate::source::TlsRequiredError>()
                .is_some()
        }) {
            e.context(
                "rivet init has no config file to add a `tls:` block to (it generates one) — \
                 re-run with `--tls verify-full` (add `--tls-ca <pem>` for a private CA), or \
                 `--tls disable` if this network path is already trusted; the chosen posture \
                 is written into the scaffold's `source.tls:` block",
            )
        } else {
            e
        }
    })
}

/// `--tls` / `--tls-ca` → the [`TlsConfig`] init connects with and scaffolds.
fn resolve_init_tls(
    mode: Option<crate::config::TlsMode>,
    ca: Option<String>,
) -> Result<Option<crate::config::TlsConfig>> {
    use crate::config::TlsMode;
    let Some(mode) = mode else {
        return Ok(None);
    };
    if ca.is_some() && matches!(mode, TlsMode::Disable | TlsMode::Require) {
        crate::rivet_bail!(
            crate::error::codes::CLI_OPTION_UNSUPPORTED,
            "--tls-ca is meaningless with `--tls {}`: that mode never verifies the server \
             certificate, so the CA would be silently ignored. Use `--tls verify-ca` or \
             `--tls verify-full` (or drop --tls-ca).",
            mode
        );
    }
    Ok(Some(crate::config::TlsConfig {
        mode,
        ca_file: ca,
        ..Default::default()
    }))
}

fn dispatch_plan(args: crate::cli::args::PlanArgs) -> Result<()> {
    let crate::cli::args::PlanArgs {
        config,
        export,
        params,
        output,
        annotate_waves,
        format,
        date,
    } = args;
    let date = date.map(|s| parse_iso_date("--date", &s)).transpose()?;
    let p = parse_params(&params)?;
    let p = if p.is_empty() { None } else { Some(p) };
    if let Some(name) = export.as_deref() {
        check_export_selection(&Config::load_with_params(&config, p.as_ref())?, Some(name))?;
    }
    let fmt = match format {
        PlanFormat::Pretty => pipeline::PlanOutputFormat::Pretty,
        PlanFormat::Json => pipeline::PlanOutputFormat::Json(output),
    };
    pipeline::run_plan_command(
        ASSEMBLY,
        &CommandState::of(&config),
        export.as_deref(),
        p.as_ref(),
        fmt,
        annotate_waves,
        date,
    )
}

/// The `YYYY-MM-DD` value of `flag`, refused as `RIVET_CLI_VALUE_INVALID` before any destination is opened.
fn parse_iso_date(flag: &str, s: &str) -> Result<chrono::NaiveDate> {
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|e| {
        crate::error::coded(
            crate::error::codes::CLI_VALUE_INVALID,
            format!("invalid {flag} '{s}': expected YYYY-MM-DD ({e})"),
        )
    })
}

fn dispatch_validate(args: crate::cli::args::ValidateArgs) -> Result<()> {
    let crate::cli::args::ValidateArgs {
        config,
        export,
        format,
        depth,
        output,
        date,
        run_id,
        prefix,
    } = args;
    if let Some(name) = export.as_deref() {
        check_export_selection(&Config::load(&config)?, Some(name))?;
    }
    let fmt = match format {
        ValidateFormat::Pretty => pipeline::ValidateOutputFormat::Pretty,
        ValidateFormat::Json => pipeline::ValidateOutputFormat::Json(output),
    };
    let parsed_date = date.map(|s| parse_iso_date("--date", &s)).transpose()?;
    let target = pipeline::ValidateTarget {
        date: parsed_date,
        run_id,
        prefix_override: prefix,
        depth,
    };
    pipeline::run_validate_command(
        ASSEMBLY,
        &CommandState::of(&config),
        export.as_deref(),
        fmt,
        target,
    )
}

fn dispatch_reconcile(
    config: String,
    export: String,
    format: ReconcileFormat,
    output: Option<String>,
    params: Vec<String>,
) -> Result<()> {
    let p = parse_params(&params)?;
    let p = if p.is_empty() { None } else { Some(p) };
    check_export_selection(
        &Config::load_with_params(&config, p.as_ref())?,
        Some(&export),
    )?;
    let fmt = match format {
        ReconcileFormat::Pretty => pipeline::ReconcileOutputFormat::Pretty,
        ReconcileFormat::Json => pipeline::ReconcileOutputFormat::Json(output),
    };
    pipeline::run_reconcile_command(
        ENGINES,
        &CommandState::of(&config),
        &export,
        p.as_ref(),
        fmt,
    )
}

fn dispatch_repair(args: crate::cli::args::RepairArgs) -> Result<()> {
    let crate::cli::args::RepairArgs {
        config,
        export,
        report,
        execute,
        format,
        output,
        params,
    } = args;
    let p = parse_params(&params)?;
    let p = if p.is_empty() { None } else { Some(p) };
    check_export_selection(
        &Config::load_with_params(&config, p.as_ref())?,
        Some(&export),
    )?;
    let source = match report {
        Some(path) => pipeline::RepairReportSource::File(path),
        None => pipeline::RepairReportSource::Auto,
    };
    let fmt = match format {
        ReconcileFormat::Pretty => pipeline::RepairOutputFormat::Pretty,
        ReconcileFormat::Json => pipeline::RepairOutputFormat::Json(output),
    };
    pipeline::run_repair_command(
        ASSEMBLY,
        &CommandState::of(&config),
        &export,
        p.as_ref(),
        source,
        execute,
        fmt,
    )
}

fn dispatch_state(action: StateAction) -> Result<()> {
    match action {
        StateAction::Show { config, json } => {
            pipeline::show_state(&CommandState::of(&config), json)
        }
        StateAction::Reset { config, export } => {
            pipeline::reset_state(&CommandState::of(&config), &export)
        }
        StateAction::Accept {
            config,
            export,
            params,
        } => {
            let p = parse_params(&params)?;
            let p = if p.is_empty() { None } else { Some(p) };
            pipeline::accept_state(ASSEMBLY, &CommandState::of(&config), &export, p.as_ref())
        }
        StateAction::MoveSlot { config, export } => {
            pipeline::move_slot(ENGINES, &CommandState::of(&config), &export)
        }
        StateAction::MoveTarget { config, from, to } => {
            let state = CommandState::of(&config);
            let moved = load::move_target::move_target(WAREHOUSES, &config, &state, &from, &to)?;
            for line in moved {
                println!("{line}");
            }
            Ok(())
        }
        StateAction::Files {
            config,
            export,
            last,
            json,
        } => pipeline::show_files(&CommandState::of(&config), export.as_deref(), last, json),
        StateAction::ResetChunks {
            config,
            export,
            stuck_checkpoints,
        } => {
            if stuck_checkpoints {
                pipeline::reset_chunk_checkpoints_stuck(&CommandState::of(&config))
            } else if let Some(name) = export {
                pipeline::reset_chunk_checkpoint(&CommandState::of(&config), &name)
            } else {
                Ok(())
            }
        }
        StateAction::Chunks {
            config,
            export,
            json,
        } => pipeline::show_chunk_checkpoint(&CommandState::of(&config), &export, json),
        StateAction::Progression { config, export } => {
            pipeline::show_progression(&CommandState::of(&config), export.as_deref())
        }
        StateAction::Runs {
            config,
            running,
            last,
            json,
        } => show_runs(&config, running, last, json),
        StateAction::FinishRun { config, run_id } => finish_run_cmd(&config, &run_id),
        StateAction::Vacuum { config } => vacuum_cmd(&config),
        StateAction::Copy { config, to } => copy_state_cmd(&config, to),
        StateAction::Loads {
            config,
            target,
            last,
        } => show_loads(&config, target.as_deref(), last),
    }
}

/// `rivet state runs`: the run-status ledger, newest first.
fn require_config_file(config: &str) -> Result<()> {
    if std::path::Path::new(config).is_file() {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::CONFIG_FILE_UNREADABLE,
        "config '{config}' is not a file — refusing to answer from the state DB its \
         directory would imply (a fresh empty DB reads as an all-clear verdict)"
    )
}

fn show_runs(config: &str, running_only: bool, last: usize, json: bool) -> Result<()> {
    require_config_file(config)?;
    let state = CommandState::of(config);
    let store = state.store()?;
    let rows = store.runs().recent_run_status(last, running_only)?;
    if json {
        let arr: Vec<serde_json::Value> = rows
            .iter()
            .map(|r| {
                serde_json::json!({
                    "run_id": r.run_id,
                    "export_name": r.export_name,
                    "prefix": r.prefix,
                    "status": r.status,
                    "started_at": r.started_at,
                    "finished_at": if r.finished_at.is_empty() {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::String(r.finished_at.clone())
                    },
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::to_string_pretty(&arr)
                .or_code(&crate::error::codes::INTERNAL_RUN_INVARIANT)?
        );
        return Ok(());
    }
    if rows.is_empty() {
        let msg = if last == 0 {
            "--last 0 shows no rows by construction — raise it to inspect the ledger"
        } else if running_only {
            "no running rows — no run-status row is freezing any prefix"
        } else {
            "no runs recorded in the state DB yet"
        };
        println!("{msg}");
        return Ok(());
    }
    println!(
        "{:<28} {:<20} {:<11} {:<25} {:<25} PREFIX",
        "RUN ID", "EXPORT", "STATUS", "STARTED", "FINISHED"
    );
    for r in &rows {
        let finished = if r.finished_at.is_empty() {
            "-"
        } else {
            r.finished_at.as_str()
        };
        println!(
            "{:<28} {:<20} {:<11} {:<25} {:<25} {}",
            crate::redact::one_line(&r.run_id),
            crate::redact::one_line(&r.export_name),
            r.status,
            r.started_at,
            finished,
            crate::redact::one_line(&r.prefix)
        );
    }
    if running_only {
        println!(
            "\nA `running` row with NO live extract is a crash remnant: it makes gc spare \
             the prefix and cleanup refuse, forever (supersession needs a newer SUCCESS). \
             Close one you KNOW is dead with `rivet state finish-run -c <config> --run-id <id>`."
        );
    }
    Ok(())
}

/// `rivet state finish-run`: stamp a dead run's row `interrupted`.
fn copy_state_cmd(config: &str, to: Option<crate::secret::Secret>) -> Result<()> {
    require_config_file(config)?;
    let (source, target) = crate::state::copy::endpoints(config, to)?;
    let report = crate::state::copy::copy_sqlite_to_postgres(&source, target.expose())?;
    for (table, rows) in &report.tables {
        println!("  {table}: {rows} row(s)");
    }
    println!(
        "{}",
        crate::state::copy::done_note(&source, &target, &report, &checkpoint_files(config))
    );
    Ok(())
}

/// The `cdc.checkpoint` files a config's exports name, resolved as a run resolves them.
fn checkpoint_files(config: &str) -> Vec<std::path::PathBuf> {
    let Ok(cfg) = crate::config::Config::load(config) else {
        return Vec::new();
    };
    let dir = std::path::Path::new(config)
        .parent()
        .unwrap_or(std::path::Path::new("."));
    cfg.exports
        .iter()
        .filter_map(|e| e.cdc.as_ref()?.checkpoint.as_ref())
        .map(|p| crate::source::cdc::resolve_checkpoint(p, dir))
        .collect()
}

fn vacuum_cmd(config: &str) -> Result<()> {
    require_config_file(config)?;
    match CommandState::of(config).store()?.vacuum()? {
        Some((before, after)) => println!(
            "state DB vacuumed: {:.1} MB -> {:.1} MB",
            crate::scalar::to_f64(before) / 1e6,
            crate::scalar::to_f64(after) / 1e6
        ),
        None => println!(
            "state DB is PostgreSQL: nothing to do, its autovacuum reuses free space \
             (run VACUUM FULL yourself to return it to the OS)"
        ),
    }
    Ok(())
}

fn finish_run_cmd(config: &str, run_id: &str) -> Result<()> {
    use crate::state::FinishOutcome;
    require_config_file(config)?;
    match pipeline::finish_run(&CommandState::of(config), run_id)? {
        FinishOutcome::Stamped => {
            println!(
                "run '{run_id}' stamped `interrupted` — the ledger no longer counts it as \
                 writing. If the export writes to a CLOUD destination, its crash left a \
                 `running` marker in the bucket too; the next `rivet load` over this state \
                 DB retires that marker in its gc pass (a load from another host cannot, \
                 and keeps sparing conservatively)."
            );
            Ok(())
        }
        FinishOutcome::AlreadyTerminal(status) => {
            println!(
                "run '{run_id}' is already terminal (`{status}`) — nothing to do; it does \
                 not freeze any prefix"
            );
            Ok(())
        }
        FinishOutcome::NotFound => crate::rivet_bail!(
            crate::error::codes::CLI_RUN_ID_UNKNOWN,
            "no run-status row has run_id '{run_id}' — check `rivet state runs -c \
             <config>`; refusing to report success for a stamp that touched nothing"
        ),
    }
}

/// `rivet state loads`: print the load ledger — one row per recorded `rivet load`, newest first.
fn empty_loads_message(target: Option<&str>, last: usize) -> Option<String> {
    if last == 0 {
        return None;
    }
    Some(match target {
        Some(t) => format!("no loads match --target '{t}'"),
        None => "no loads recorded in the state DB yet".to_string(),
    })
}

/// The server a load went to, `-` where the ledger names none.
fn shown_server(target: &crate::state::TargetTable) -> &str {
    match target.server.as_str() {
        "" => "-",
        server => server,
    }
}

fn show_loads(config: &str, target: Option<&str>, last: usize) -> Result<()> {
    let state = CommandState::of(config);
    let store = state.store()?;
    let loads = store.loads().recent_loads(target, last)?;
    if loads.is_empty() {
        if let Some(msg) = empty_loads_message(target, last) {
            println!("{msg}");
        }
        return Ok(());
    }
    let width = loads
        .iter()
        .map(|l| shown_server(&l.target).len())
        .max()
        .unwrap_or_default()
        .max("server".len());
    println!(
        "{:<26} {:<10} {:<6} {:>10} {:<8} {:>4}  {:<width$}  target",
        "finished_at", "warehouse", "mode", "rows", "status", "runs", "server"
    );
    for l in &loads {
        println!(
            "{:<26} {:<10} {:<6} {:>10} {:<8} {:>4}  {:<width$}  {}",
            l.finished_at,
            l.warehouse,
            l.mode,
            l.rows_loaded,
            l.status,
            l.source_run_ids.len(),
            shown_server(&l.target),
            l.target.table,
        );
    }
    Ok(())
}

#[cfg(test)]
mod state_accept_dispatch_tests {
    use crate::cli::dispatch::{StateAction, dispatch_state};

    /// `rivet state accept` reaches its command with its params.
    #[test]
    fn state_accept_is_dispatched_with_its_params() {
        let accept = |params: &[&str]| {
            dispatch_state(StateAction::Accept {
                config: "/nonexistent/rivet-accept.yaml".into(),
                export: "orders".into(),
                params: params.iter().map(|p| p.to_string()).collect(),
            })
        };
        let missing = accept(&["spent=1"]).expect_err("no such config");
        assert!(format!("{missing:#}").contains("not found"), "{missing:#}");
        assert!(accept(&["no-equals-sign"]).is_err());
    }
}

#[cfg(test)]
mod loads_listing_tests {
    use crate::cli::dispatch::{empty_loads_message, shown_server};
    use crate::state::TargetTable;

    /// A load whose row names no server is listed with a dash.
    #[test]
    fn a_load_without_a_server_is_listed_with_a_dash() {
        assert_eq!(shown_server(&TargetTable::new("", "d.t")), "-");
        assert_eq!(shown_server(&TargetTable::new("ch-a", "d.t")), "ch-a");
    }

    #[test]
    fn empty_loads_message_distinguishes_zero_request_and_filter_miss() {
        assert_eq!(empty_loads_message(None, 0), None);
        assert_eq!(empty_loads_message(Some("x"), 0), None);
        assert_eq!(
            empty_loads_message(Some("x"), 5).unwrap(),
            "no loads match --target 'x'"
        );
        assert!(
            empty_loads_message(None, 5)
                .unwrap()
                .contains("no loads recorded")
        );
    }
}

#[cfg(test)]
mod check_plan_report_tests {
    use crate::cli::dispatch;
    use crate::pipeline::planning::test_support::admitted;
    use crate::pipeline::planning::{AdmittedExport, PlannedExport};
    use crate::plan::DiagnosticLevel;
    use crate::plan::validate::Diagnostic;

    /// `check --strict` plans strict and a bare `check` does not.
    #[test]
    fn check_plans_strict_only_under_the_strict_flag() {
        assert!(dispatch::check_plan_flags(true).strict);
        assert!(!dispatch::check_plan_flags(false).strict);
    }

    fn planned(diags: Vec<Diagnostic>) -> AdmittedExport {
        admitted(PlannedExport {
            plan: crate::plan::test_support::test_plan(),
            diags,
        })
    }

    fn diag(level: DiagnosticLevel, rule: &'static str) -> Diagnostic {
        Diagnostic {
            level,
            rule,
            message: format!("{rule} said"),
        }
    }

    /// A refused plan prints its `Rejected: export` line in text mode, nothing under `--json`, and refuses in both.
    #[test]
    fn a_refused_plan_is_printed_in_text_mode_only_and_refuses_in_both() {
        for json in [false, true] {
            let plans = vec![("orders".to_string(), Err(test_anyhow!("no table")))];
            let (lines, refused) = dispatch::plan_report(plans, json);
            let want: &[&str] = if json {
                &[]
            } else {
                &["Rejected: export 'orders': no table"]
            };
            assert_eq!(lines, want, "json={json}");
            assert_eq!(format!("{:#}", refused.unwrap()), "no table");
        }
    }

    /// Each diagnostic level keeps its own label in text mode and prints nothing under `--json`.
    #[test]
    fn diagnostics_are_labelled_by_level_in_text_mode_and_silent_under_json() {
        let diags = || {
            vec![
                diag(DiagnosticLevel::Rejected, "r1"),
                diag(DiagnosticLevel::Warning, "w1"),
                diag(DiagnosticLevel::Degraded, "d1"),
            ]
        };
        let (lines, refused) =
            dispatch::plan_report(vec![("a".into(), Ok(planned(diags())))], false);
        assert_eq!(
            lines,
            [
                "Rejected: [r1] r1 said",
                "Warning: [w1] w1 said",
                "Degraded: [d1] d1 said"
            ]
        );
        assert!(refused.is_none());
        let (lines, refused) =
            dispatch::plan_report(vec![("a".into(), Ok(planned(diags())))], true);
        assert!(lines.is_empty() && refused.is_none());
    }
}

#[cfg(test)]
mod check_plan_compatibility_tests {
    use crate::cli::dispatch;

    /// A plan that fails to build is a blocking `check` finding, never a skip.
    #[test]
    fn a_plan_that_does_not_build_fails_the_check() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(
            &cfg,
            "source:\n  type: postgres\n  url: postgresql://u:p@127.0.0.1:1/db\n\
             exports:\n  - name: orders\n    query_file: missing.sql\n    mode: full\n\
             \x20   format: parquet\n    destination:\n      type: local\n      path: ./out\n",
        )
        .unwrap();
        let plans = dispatch::batch_plans(
            &crate::pipeline::sessions::RunSessions::of_questions(crate::targets::ASSEMBLY),
            &crate::state::CommandState::of(cfg.to_str().unwrap()),
            None,
            None,
            false,
        )
        .unwrap();
        assert!(dispatch::planned_strategies(&plans).is_empty());
        let err = dispatch::report_plan_compatibility(plans, false)
            .expect_err("an unbuildable plan must fail `check`");
        let text = format!("{err:#}");
        assert!(text.contains("No such file"), "{text}");
    }
}

#[cfg(test)]
mod init_tls_tests {
    use crate::cli::args::{Cli, Commands};
    use crate::cli::dispatch;
    use crate::cli::dispatch::resolve_init_tls;
    use crate::config::TlsMode;
    use clap::Parser as _;

    /// Both directions of the pure resolver — an over-strict and an under-strict `--tls-ca` handling are the same bug from opposite sides.
    #[test]
    fn tls_ca_pairs_only_with_verifying_modes() {
        for mode in [TlsMode::VerifyCa, TlsMode::VerifyFull] {
            let t = resolve_init_tls(Some(mode), Some("/ca.pem".into()))
                .expect("verifying mode + CA is the intended pairing")
                .expect("some config");
            assert_eq!(t.ca_file.as_deref(), Some("/ca.pem"));
        }
        for mode in [TlsMode::Disable, TlsMode::Require] {
            let err = resolve_init_tls(Some(mode), Some("/ca.pem".into()))
                .expect_err("a CA that would be silently ignored must be refused");
            assert!(err.to_string().contains("--tls-ca"), "{err}");
        }
        assert!(resolve_init_tls(None, None).unwrap().is_none());
        let t = resolve_init_tls(Some(TlsMode::Disable), None)
            .unwrap()
            .unwrap();
        assert_eq!(t.mode, TlsMode::Disable);
        assert!(t.ca_file.is_none() && !t.accept_invalid_certs);
    }

    /// The TLS gate's remedy, as `rivet init` sees it.
    #[test]
    fn init_against_a_remote_host_names_the_flag_not_the_config_block() {
        let url = "mysql://u:p@203.0.113.9:3306/db";
        let cli = Cli::try_parse_from(["rivet", "init", "--source", url]).unwrap();
        let Commands::Init(args) = cli.command else {
            panic!("expected Init command");
        };
        let err = dispatch::dispatch_init(args).expect_err("remote + no --tls must refuse");
        let text = format!("{err:#}");
        assert!(text.contains("--tls verify-full"), "{text}");
        assert!(
            err.chain().any(|c| c
                .downcast_ref::<crate::source::TlsRequiredError>()
                .is_some()),
            "the refusal must carry the typed marker, not just prose"
        );
    }
}

#[cfg(test)]
mod cdc_stream_polarity_tests {
    use crate::cli::dispatch::cdc_until_current;

    /// `--stream` and `until_current` are exact opposites.
    #[test]
    fn stream_is_the_exact_inverse_of_the_open_time_bound() {
        assert!(
            cdc_until_current(false),
            "no --stream: a `rivet cdc` run drains to the OPEN-TIME snapshot and exits"
        );
        assert!(
            !cdc_until_current(true),
            "--stream is the daemon: it must NOT clip at the open bound"
        );
    }
}

#[cfg(test)]
mod subcommand_error_tests {
    use crate::state::CommandState;
    use clap::Parser;

    use crate::cli::args::Cli;
    use crate::cli::dispatch;

    /// `run` and `cdc` hand their subcommand's failure back, never a silent success.
    #[test]
    fn run_and_cdc_return_the_subcommand_error() {
        let dispatch = |argv: &[&str]| dispatch::dispatch(Cli::try_parse_from(argv).unwrap());
        let run = dispatch(&["rivet", "run", "--config", "/nonexistent/rivet.yaml"]);
        assert!(run.is_err(), "run over a missing config succeeded");
        let cdc = dispatch(&["rivet", "cdc", "--source", "nosuch://h/db", "--table", "t"]);
        assert!(cdc.is_err(), "cdc over an unknown scheme succeeded");
    }

    /// `check` hands the preflight the strategy of every batch plan that built, and a CDC stream is asked its prerequisites, which an unreachable source refuses.
    #[test]
    fn check_plans_each_batch_export_once_and_names_its_strategy() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(
            &cfg,
            "source:\n  type: postgres\n  url: postgresql://u:p@127.0.0.1:1/db\n\
             exports:\n\
             \x20 - name: ranged\n    query: SELECT * FROM t\n    mode: chunked\n    chunk_column: id\n\
             \x20   format: parquet\n    destination: { type: local, path: ./out/a }\n\
             \x20 - name: whole\n    query: SELECT * FROM t\n    mode: full\n\
             \x20   format: parquet\n    destination: { type: local, path: ./out/b }\n\
             \x20 - name: stream\n    tables: [t]\n    mode: cdc\n\
             \x20   format: parquet\n    destination: { type: local, path: ./out/c }\n",
        )
        .unwrap();
        let path = cfg.to_str().unwrap();
        let plans = dispatch::batch_plans(
            &crate::pipeline::sessions::RunSessions::of_questions(crate::targets::ASSEMBLY),
            &crate::state::CommandState::of(path),
            None,
            None,
            false,
        )
        .unwrap();
        let names: Vec<&str> = plans.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["ranged", "whole", "stream"]);
        assert!(plans[2].1.is_err());
        let strategies = dispatch::planned_strategies(&plans);
        assert!(matches!(
            strategies.get("ranged"),
            Some(crate::plan::ExtractionStrategy::Chunked(c)) if c.column == "id"
        ));
        assert!(matches!(
            strategies.get("whole"),
            Some(crate::plan::ExtractionStrategy::Snapshot)
        ));
        let refused = dispatch::report_plan_compatibility(plans, false).unwrap_err();
        assert!(format!("{refused:#}").contains("127.0.0.1"), "{refused:#}");
        let one = dispatch::batch_plans(
            &crate::pipeline::sessions::RunSessions::of_questions(crate::targets::ASSEMBLY),
            &crate::state::CommandState::of(path),
            Some("whole"),
            None,
            false,
        )
        .unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].0, "whole");
    }

    /// A name two plans share (a declared export and a partition child) is planned only when both built, in either order.
    #[test]
    fn a_name_a_refused_plan_shares_is_not_planned() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(
            &cfg,
            "source:\n  type: postgres\n  url: postgresql://u:p@127.0.0.1:1/db\n\
             exports:\n\
             \x20 - name: kept\n    query: SELECT * FROM t\n    mode: full\n\
             \x20   format: parquet\n    destination: { type: local, path: ./out/a }\n\
             \x20 - name: shared\n    query: SELECT * FROM t\n    mode: full\n\
             \x20   format: parquet\n    destination: { type: local, path: ./out/b }\n",
        )
        .unwrap();
        let built = |name: &str| {
            let plans = dispatch::batch_plans(
                &crate::pipeline::sessions::RunSessions::of_questions(crate::targets::ASSEMBLY),
                &crate::state::CommandState::of(cfg.to_str().unwrap()),
                Some(name),
                None,
                false,
            )
            .unwrap();
            plans.into_iter().next().unwrap()
        };
        let refusal = || ("shared".to_string(), Err(test_anyhow!("override refused")));
        let both = [built("kept"), built("shared"), refusal()];
        let both_reversed = [refusal(), built("shared"), built("kept")];
        for plans in [&both[..], &both_reversed[..]] {
            let strategies = dispatch::planned_strategies(plans);
            assert!(strategies.contains_key("kept"), "{strategies:?}");
            assert!(!strategies.contains_key("shared"), "{strategies:?}");
        }
        assert!(dispatch::planned_strategies(&[built("shared")]).contains_key("shared"));
    }

    /// A whole-config `check` plans the exports a run runs and asks a CDC export its prerequisites, and leaves a backfill recipe out.
    #[test]
    fn check_leaves_a_backfill_recipe_out_of_a_whole_config_and_keeps_it_when_named() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(
            &cfg,
            "source:\n  type: postgres\n  url: postgresql://u:p@127.0.0.1:1/db\n\
             exports:\n\
             \x20 - name: base\n    table: t\n    mode: full\n\
             \x20   format: parquet\n    destination: { type: stdout }\n\
             \x20 - name: whole\n    table: u\n    mode: full\n\
             \x20   format: parquet\n    destination: { type: local, path: ./out/b }\n\
             \x20 - name: stream\n    tables: [t]\n    mode: cdc\n\
             \x20   cdc: { backfill: auto, checkpoint: ./c.ckpt }\n\
             \x20   format: parquet\n    destination: { type: local, path: ./out/c }\n",
        )
        .unwrap();
        let path = cfg.to_str().unwrap();
        let names = |plans: &[dispatch::BatchPlan]| -> Vec<String> {
            plans.iter().map(|(n, _)| n.clone()).collect()
        };
        let whole = dispatch::batch_plans(
            &crate::pipeline::sessions::RunSessions::of_questions(crate::targets::ASSEMBLY),
            &crate::state::CommandState::of(path),
            None,
            None,
            false,
        )
        .unwrap();
        assert_eq!(names(&whole), ["whole", "stream"]);
        let refused = dispatch::report_plan_compatibility(whole, false).unwrap_err();
        assert!(format!("{refused:#}").contains("127.0.0.1"), "{refused:#}");
        let named = dispatch::batch_plans(
            &crate::pipeline::sessions::RunSessions::of_questions(crate::targets::ASSEMBLY),
            &crate::state::CommandState::of(path),
            Some("base"),
            None,
            false,
        )
        .unwrap();
        assert_eq!(names(&named), ["base"]);
    }

    /// `check` asks a CDC export its prerequisites before its pending baseline leg, whatever the baseline; `plan` asks neither.
    #[test]
    fn check_plans_the_pending_baseline_leg_of_a_cdc_export_and_only_that() {
        let dir = tempfile::tempdir().unwrap();
        let write = |cdc: &str, name: &str| {
            let cfg = dir.path().join(name);
            std::fs::write(
                &cfg,
                format!(
                    "source:\n  type: postgres\n  url: postgresql://u:p@127.0.0.1:1/db\n\
                     exports:\n\
                     \x20 - name: s\n    table: t\n    mode: cdc\n\
                     \x20   cdc: {cdc}\n    format: parquet\n    destination: {{ type: local, path: ./out }}\n"
                ),
            )
            .unwrap();
            cfg.to_str().unwrap().to_string()
        };
        let names = |plans: &[dispatch::BatchPlan]| -> Vec<String> {
            plans.iter().map(|(n, _)| n.clone()).collect()
        };
        let pending = write("{ initial: snapshot, checkpoint: ./c.ckpt }", "a.yaml");
        let plans = dispatch::batch_plans(
            &crate::pipeline::sessions::RunSessions::of_questions(crate::targets::ASSEMBLY),
            &crate::state::CommandState::of(&pending),
            None,
            None,
            false,
        )
        .unwrap();
        assert_eq!(names(&plans), ["s"]);
        let config = crate::config::Config::load_with_params(&pending, None).unwrap();
        let none = crate::pipeline::planning::plan_run(
            crate::targets::ASSEMBLY,
            &config,
            &CommandState::of(&pending),
            None,
            None,
            dispatch::check_plan_flags(false),
            false,
        )
        .unwrap();
        assert!(none.is_empty());
        let stream_only = write("{ slot: s, checkpoint: ./c.ckpt }", "b.yaml");
        let asked = dispatch::batch_plans(
            &crate::pipeline::sessions::RunSessions::of_questions(crate::targets::ASSEMBLY),
            &crate::state::CommandState::of(&stream_only),
            None,
            None,
            false,
        )
        .unwrap();
        assert_eq!(names(&asked), ["s"]);
        std::fs::create_dir_all(dir.path().join("out/snapshot")).unwrap();
        std::fs::write(dir.path().join("out/snapshot/_SUCCESS"), b"{}").unwrap();
        let done = write("{ initial: snapshot, checkpoint: ./c.ckpt }", "c.yaml");
        let asked = dispatch::batch_plans(
            &crate::pipeline::sessions::RunSessions::of_questions(crate::targets::ASSEMBLY),
            &crate::state::CommandState::of(&done),
            None,
            None,
            false,
        )
        .unwrap();
        assert_eq!(names(&asked), ["s"]);
    }

    /// `rivet check` ends with the refusal of `run` for a config the planner refuses, before any connection is made.
    #[test]
    fn check_fails_on_a_config_the_planner_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(
            &cfg,
            "source:\n  type: postgres\n  url: postgresql://u:p@127.0.0.1:1/db\n\
             exports:\n  - name: orders\n    query: SELECT * FROM orders\n    mode: chunked\n\
             \x20   chunk_by_key: id\n    format: parquet\n\
             \x20   destination: { type: local, path: ./out }\n",
        )
        .unwrap();
        let path = cfg.to_str().unwrap().to_string();
        let err = dispatch::dispatch_check(path, None, vec![], false, false, false, None)
            .expect_err("a config the planner refuses must fail `check`");
        assert_eq!(
            crate::error::error_code(&err),
            Some(crate::error::codes::CONFIG_MODE_SETTING_INVALID.id),
            "{err:#}"
        );
    }

    /// A failed probe gives way to a coded refusal of `run` alone, and its words stand beside one that does not repeat them.
    #[test]
    fn a_failed_probe_gives_way_to_a_coded_refusal_only() {
        use crate::error::{coded, codes};
        let stop = |refusal: Option<anyhow::Error>| {
            let probe = coded(codes::CLI_PREFLIGHT_FAILED, "the probe");
            let plans = refusal.map(|e| ("orders".to_string(), Err(e)));
            let (stop, beside) = dispatch::stop_of(probe, plans.into_iter().collect());
            (crate::error::error_code(&stop), beside.is_some())
        };
        let own = (Some(codes::CLI_PREFLIGHT_FAILED.id), false);
        assert_eq!(stop(None), own);
        let library = std::io::Error::other("a library's words");
        let met = anyhow::Error::surfaced(&codes::SOURCE_QUERY_FAILED, library);
        assert_eq!(stop(Some(met)), own);
        let run = Some(codes::CONFIG_YAML_INVALID.id);
        let refusal = |words| Some(coded(codes::CONFIG_YAML_INVALID, words));
        assert_eq!(stop(refusal("no")), (run, true));
        let repeated = format!("{:#}", coded(codes::CLI_PREFLIGHT_FAILED, "the probe"));
        assert_eq!(stop(refusal(&repeated)), (run, false));
    }

    /// A text-mode `check` closes with the next-run hint only when it ends clean, and offers `--validate` only when no export would refuse it.
    #[test]
    fn only_a_clean_check_prints_the_next_run_hint() {
        let offered = |verify: &str| {
            let cfg = crate::config::Config::from_yaml(&format!(
                "source: {{ type: postgres, url: postgresql://u@127.0.0.1:1/db }}\n\
                 exports:\n  - name: orders\n    table: orders\n    format: parquet\n\
                 \x20   destination: {{ type: local, path: ./out }}\n    verify: {verify}\n"
            ))
            .unwrap();
            let unvalidatable = dispatch::warn_unvalidatable_exports(&cfg.exports);
            dispatch::closing_hint(true, false, "r.yaml", unvalidatable).unwrap()
        };
        let clean = offered("size");
        assert!(clean.contains("Looks good. Next: rivet run -c r.yaml"));
        assert!(clean.contains(" --validate   # export"), "{clean}");
        let unmeetable = offered("content");
        assert!(unmeetable.contains("Looks good. Next: rivet run -c r.yaml"));
        assert!(!unmeetable.contains("--validate"), "{unmeetable}");
        for (clean, json) in [(false, false), (false, true), (true, true)] {
            assert_eq!(dispatch::closing_hint(clean, json, "r.yaml", false), None);
        }
    }
}

#[cfg(test)]
mod error_code_tests {
    use crate::cli::dispatch;

    #[test]
    fn an_unknown_run_id_and_an_unknown_target_are_refused_by_code() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(&cfg, "exports: []\n").unwrap();
        let err = dispatch::finish_run_cmd(cfg.to_str().unwrap(), "no-such-run").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_RUN_ID_UNKNOWN", 1);
        let err = dispatch::parse_cli_target("nope").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_TARGET_UNKNOWN", 1);
    }

    #[test]
    fn a_date_flag_parses_one_iso_day_and_refuses_the_rest_by_code() {
        assert_eq!(
            dispatch::parse_iso_date("--date", "2026-05-21").unwrap(),
            chrono::NaiveDate::from_ymd_opt(2026, 5, 21).unwrap()
        );
        let err = dispatch::parse_iso_date("--date", "21/05/2026").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_VALUE_INVALID", 1);
        assert!(format!("{err:#}").contains("invalid --date '21/05/2026'"));
    }
}

#[cfg(test)]
mod init_snowflake_flags_tests {
    use crate::cli::dispatch::InitSnowflakeFlags;

    fn flags(v: [Option<&str>; 8]) -> InitSnowflakeFlags {
        let [
            account,
            user,
            private_key_path,
            role,
            warehouse,
            database,
            schema,
            storage_integration,
        ] = v.map(|s| s.map(str::to_string));
        InitSnowflakeFlags {
            account,
            user,
            private_key_path,
            role,
            warehouse,
            database,
            schema,
            storage_integration,
        }
    }

    /// No flag, no target; every required one, the target with those values.
    #[test]
    fn the_snowflake_flags_become_a_target_only_when_every_value_is_given() {
        assert_eq!(flags([None; 8]).named().unwrap(), []);
        let all = [
            Some("a"),
            Some("u"),
            Some("/k.p8"),
            None,
            Some("w"),
            Some("d"),
            Some("s"),
            Some("i"),
        ];
        let want: Vec<(&str, String)> = crate::targets::tests::SNOWFLAKE_FLAGS
            .into_iter()
            .map(|(flag, value)| (flag, value.to_string()))
            .collect();
        assert_eq!(flags(all).named().unwrap(), want);
        let mut with_role = all;
        with_role[3] = Some("R");
        assert_eq!(
            flags(with_role).named().unwrap().last(),
            Some(&("--snowflake-role", "R".to_string()))
        );
        let mut blank_role = all;
        blank_role[3] = Some(" ");
        let e = flags(blank_role).named().unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_CLI_VALUE_INVALID")
        );
        assert!(e.to_string().contains("--snowflake-role"), "{e}");
        let mut blank = all;
        blank[5] = Some(" ");
        let blank = flags(blank).named().unwrap_err();
        assert_eq!(
            crate::error::error_code(&blank),
            Some("RIVET_CLI_VALUE_INVALID")
        );
        assert!(
            blank.to_string().contains("--snowflake-database"),
            "{blank}"
        );
        for (at, flag) in [
            (1, "--snowflake-user"),
            (2, "--snowflake-private-key-path"),
            (7, "--snowflake-storage-integration"),
        ] {
            let mut gap = all;
            gap[at] = None;
            let missing = flags(gap).named().unwrap_err();
            assert_eq!(
                crate::error::error_code(&missing),
                Some("RIVET_CLI_OPTION_UNSUPPORTED")
            );
            assert!(
                missing.to_string().contains(&format!("{flag} is missing")),
                "{missing}"
            );
        }
    }
}

#[cfg(test)]
mod load_report_tests {
    use crate::cli::dispatch;

    /// `--json` and `--summary-output` reach the report as written.
    #[test]
    fn the_load_report_carries_both_flags() {
        let r = dispatch::load_report(true, Some("out/s.json".into()));
        assert!(r.json);
        assert_eq!(
            r.summary_output,
            Some(std::path::PathBuf::from("out/s.json"))
        );
        let r = dispatch::load_report(false, None);
        assert!(!r.json && r.summary_output.is_none());
    }
}

#[cfg(test)]
mod doctor_run_plan_tests {
    use crate::cli::dispatch;

    /// `doctor` plans each batch export, then asks each CDC stream its capture prerequisites (an unreachable source refuses) and its override check, each under its own export name.
    #[test]
    fn doctor_plans_a_batch_export_then_a_cdc_stream_each_under_its_name() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let config = crate::config::Config::from_yaml(&format!(
            "source: {{ type: postgres, url: \"postgres://u:p@127.0.0.1:1/db\" }}\n\
             exports:\n\
             \x20 - name: nightly\n    table: t\n    mode: full\n    format: parquet\n\
             \x20   destination: {{ type: local, path: {out:?} }}\n\
             \x20 - name: feed\n    table: t\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: {{ slot: s, checkpoint: ./c.ckpt }}\n\
             \x20   destination: {{ type: local, path: {out:?} }}\n"
        ))
        .unwrap();
        let verdicts = dispatch::doctor_run_plan(&config, "rivet.yaml").unwrap();
        let seen: Vec<_> = verdicts
            .iter()
            .map(|(n, v)| (n.as_str(), v.is_ok()))
            .collect();
        assert_eq!(seen, [("nightly", true), ("feed", false), ("feed", true)]);
    }
}
