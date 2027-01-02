//! **`rivet apply`** — execute a previously-generated `PlanArtifact`.

use crate::scalar::count_u64;
use chrono::{DateTime, Duration, Utc};
use std::path::Path;

use crate::error::Result;
use crate::pipeline::aggregate;
use crate::pipeline::load_spec;
use crate::pipeline::run;
use crate::pipeline::summary;
use crate::plan::{ExtractionStrategy, PlanArtifact, ResolvedRunPlan, StalenessCheck};
use crate::state::{
    CommandState, ExportMetric, RunAggregate, RunAggregateEntry, StateOf, StateStore,
};

use crate::pipeline::chunked::ChunkSource;
use crate::pipeline::load_spec::record_after_run;
use crate::pipeline::summary::ApplyContext;

/// Whether `file` is a config rather than a plan artifact: its extension is `yaml` or `yml`, in any case.
fn is_config(file: &str) -> bool {
    let extension = Path::new(file).extension().unwrap_or_default();
    ["yaml", "yml"]
        .iter()
        .any(|yaml| extension.eq_ignore_ascii_case(yaml))
}

/// Run the exports of a config in waves, or in the pool of `schedule` with its split choice.
fn apply_config(
    command: &CommandState,
    opts: run::RunOptions<'_>,
    parallel: bool,
    schedule: (Option<usize>, bool),
    summary_output: Option<&Path>,
    json_output: bool,
) -> Result<()> {
    let (pool, split) = schedule;
    let Some(m) = pool else {
        if split {
            log::warn!(
                "--split applies only to `--pool` scheduling (it breaks the pool's \
                 single-export floor); ignored without --pool."
            );
        }
        return run::run_waves(command, opts, parallel, summary_output, json_output);
    };
    run::run_pool(command, opts, m, split, summary_output, json_output)
}

/// Refuse `--pool` for a sealed plan, which holds one export.
fn refuse_a_pool(pool: Option<usize>) -> Result<()> {
    if pool.is_some() {
        crate::rivet_bail!(
            crate::error::codes::CLI_OPTION_UNSUPPORTED,
            "--pool schedules a whole CONFIG's exports (it needs the full set to order by \
             duration) and does not apply to a sealed single-export plan artifact. Pass the \
             YAML config instead: `rivet apply <config.yaml> --pool N`."
        );
    }
    Ok(())
}

/// Entry point for `rivet apply <plan-file> [--parallel-export-processes] [--resume] [--force] [--summary-output PATH] [--json]`.
pub fn run_apply_command(
    (plan_file, state_of): (&str, StateOf),
    opts: run::RunOptions<'_>,
    parallel: bool,
    pool: Option<usize>,
    split: bool,
    summary_output: Option<&Path>,
    json_output: bool,
) -> Result<()> {
    let (engines, force, resume) = (opts.engines, opts.force, opts.resume);
    if is_config(plan_file) {
        return apply_config(
            &state_of(plan_file),
            opts,
            parallel,
            (pool, split),
            summary_output,
            json_output,
        );
    }
    refuse_a_pool(pool)?;
    if parallel || resume {
        log::warn!(
            "--parallel-export-processes / --resume apply only to wave-ordered config execution; ignored for a sealed plan artifact"
        );
    }

    let started_at = Utc::now();
    let artifact = PlanArtifact::from_file(plan_file)?;

    artifact.verify_integrity()?;

    reject_unrecoverable_inline_url(&artifact)?;

    let mut force_bypassed: Vec<String> = Vec::new();

    let plan_dir = Path::new(plan_file)
        .parent()
        .unwrap_or_else(|| Path::new("."));
    let command = state_of(&state_home(&artifact, plan_dir));
    let state = command.store()?;

    if let Some(run_id) = applied_by(&artifact, &state)? {
        if !force {
            let entry = say_already_applied(&artifact, &state, &run_id);
            if seeded!("already-applied-answer-text-only", false, true) {
                run::emit_machine_document(
                    &apply_document(entry, started_at, &artifact),
                    summary_output,
                    json_output,
                );
            }
            return Ok(());
        }
        force_bypassed.push("already_applied".into());
        log::warn!(
            "plan '{}': plan {} already applied by run {run_id} — extracting again because \
             --force was passed",
            artifact.export_name,
            artifact.plan_id,
        );
    }

    admit_age(&artifact, force, &mut force_bypassed)?;

    admit_cursor(&artifact, &state, force, &mut force_bypassed)?;

    readmit_sealed(engines, &artifact)?;

    let apply_context = ApplyContext {
        plan_id: artifact.plan_id.clone(),
        forced: force,
        force_bypassed,
    };
    let mut plan = artifact.resolved_plan.clone();
    plan.resolve_destination(
        &crate::destination::placeholder::PlaceholderContext::for_today(&plan.export_name),
    );
    let config = admitted_config(opts.assembly(), &artifact, &state, plan_dir, &plan)?;
    let (result, summary) = crate::pipeline::run_export_job_with_chunk_source(
        opts.assembly(),
        &plan,
        &state,
        planned_chunks(&artifact),
        plan_file,
        config.as_ref(),
        Some(apply_context),
    );
    if result.is_ok() {
        record_applied(engines, &artifact, config.as_ref(), &state, &summary);
    }

    let entry = aggregate::entry_from_summary(&summary);
    run::self_check_throughput(
        &state,
        std::slice::from_ref(&entry),
        &run::RunModes::uniform(run::run_mode_label(1, false)),
    );
    run::emit_machine_document(
        &apply_document(entry, started_at, &artifact),
        summary_output,
        json_output,
    );
    result
}

/// The path whose directory holds the state of the run a plan was made for: beside its config, or beside the plan file when that directory is gone.
fn state_home(artifact: &PlanArtifact, plan_dir: &Path) -> String {
    let state_dir = match artifact
        .config_path
        .as_deref()
        .map(Path::new)
        .and_then(Path::parent)
    {
        Some(dir) if dir.exists() => dir.to_path_buf(),
        Some(dir) => {
            log::warn!(
                "plan '{}': original config dir '{}' no longer exists; opening state next to plan file instead. \
                 Cursors and manifest history from the original run will not be visible.",
                artifact.export_name,
                dir.display(),
            );
            plan_dir.to_path_buf()
        }
        None => {
            log::warn!(
                "plan '{}': artifact has no recorded config path (pre-0.7.5 plan?). \
                 Opening state next to the plan file; this may diverge from the state \
                 used by `rivet run` for the same config.",
                artifact.export_name,
            );
            plan_dir.to_path_buf()
        }
    };
    state_dir.join(".rivet_state.db").display().to_string()
}

/// Refuse a plan older than 24 hours, or note that `--force` let it pass.
fn admit_age(artifact: &PlanArtifact, force: bool, bypassed: &mut Vec<String>) -> Result<()> {
    let warn_threshold = Duration::hours(1);
    let error_threshold = Duration::hours(24);
    let staleness = if artifact.is_reusable() {
        StalenessCheck::Fresh
    } else {
        artifact.staleness(warn_threshold, error_threshold)
    };
    match staleness {
        StalenessCheck::Fresh => {}
        StalenessCheck::StaleWarn(age) => {
            log::warn!(
                "plan '{}' is {} minutes old — consider regenerating with `rivet plan`",
                artifact.export_name,
                age.num_minutes()
            );
        }
        StalenessCheck::StaleError(age) => {
            let age_phrase = if age.num_hours() >= 48 {
                format!(
                    "{} days old (created {})",
                    age.num_days(),
                    artifact.created_at.format("%Y-%m-%d")
                )
            } else {
                format!("{} hours old", age.num_hours())
            };
            if !force {
                crate::rivet_bail!(
                    crate::error::codes::PLAN_ARTIFACT_STALE,
                    "plan '{}' is {} (limit: 24 h). Regenerate with `rivet plan` or pass --force to override.",
                    artifact.export_name,
                    age_phrase,
                );
            }
            bypassed.push("staleness".into());
            log::warn!(
                "plan '{}': ignoring staleness ({}) because --force was passed",
                artifact.export_name,
                age_phrase,
            );
        }
    }
    Ok(())
}

/// Refuse a plan whose cursor another run has moved, or note that `--force` let it pass.
fn admit_cursor(
    artifact: &PlanArtifact,
    state: &StateStore,
    force: bool,
    bypassed: &mut Vec<String>,
) -> Result<()> {
    if artifact.computed.cursor_snapshot.is_some() {
        let source = artifact.resolved_plan.source.state_key();
        let current = state
            .cursors()
            .get(&artifact.export_name, &source)?
            .last_cursor_value;
        if !artifact.cursor_matches(current.as_deref())
            && seeded!(
                "own-apply-cursor-read-as-drift",
                true,
                !state.runs().cursor_last_moved_by_plan(
                    &artifact.export_name,
                    &source,
                    &artifact.plan_id
                )?
            )
        {
            if !force {
                crate::rivet_bail!(
                    crate::error::codes::PLAN_ARTIFACT_STALE,
                    "plan '{}': cursor has drifted since plan was generated \
                     (plan snapshot: {:?}, current: {:?}). \
                     Regenerate with `rivet plan` or pass --force to skip this check.",
                    artifact.export_name,
                    artifact.computed.cursor_snapshot,
                    current,
                );
            }
            bypassed.push("cursor_drift".into());
            log::warn!(
                "plan '{}': cursor has drifted (plan snapshot: {:?}, current: {:?}) — \
                 proceeding because --force was passed",
                artifact.export_name,
                artifact.computed.cursor_snapshot,
                current,
            );
        }
    }
    Ok(())
}

/// The plan's config, once the units recorded for its export still match what the source delivers.
fn admitted_config(
    assembly: crate::pipeline::Assembly,
    artifact: &PlanArtifact,
    state: &StateStore,
    plan_dir: &Path,
    plan: &ResolvedRunPlan,
) -> Result<Option<crate::config::Config>> {
    let Some(path) = artifact.config_path.as_deref() else {
        return Ok(None);
    };
    let overrides = &plan.column_overrides;
    match crate::config::Config::load(path) {
        Ok(config) => {
            if let Some(export) = config
                .exports
                .iter()
                .find(|e| e.name == artifact.export_name)
            {
                load_spec::refuse_recorded_unit(
                    assembly, &config, export, state, plan_dir, None, overrides,
                )?;
            }
            Ok(Some(config))
        }
        Err(why) => {
            load_spec::refuse_unchecked_unit(
                assembly.warehouses,
                (&plan.source, &artifact.export_name),
                state,
                overrides,
                path,
                || {
                    let mut src = plan.connect(assembly.engines)?;
                    crate::plan::type_probe::probe_mappings(
                        src.as_mut(),
                        crate::plan::type_probe::ReadAs::by(plan),
                        plan.typed_query(),
                        overrides,
                    )
                },
                why,
            )?;
            Ok(None)
        }
    }
}

/// The one-export document `rivet apply` writes on `--summary-output` / `--json`.
fn apply_document(
    entry: RunAggregateEntry,
    started_at: DateTime<Utc>,
    artifact: &PlanArtifact,
) -> RunAggregate {
    aggregate::build(
        vec![entry],
        started_at,
        Utc::now(),
        artifact.config_path.as_deref(),
        run::run_mode_label(1, false),
    )
}

/// The run that applied this single-use plan before, if one did; a reusable plan is applied any number of times.
fn applied_by(artifact: &PlanArtifact, state: &StateStore) -> Result<Option<String>> {
    if artifact.is_reusable() {
        return Ok(None);
    }
    Ok(seeded!(
        "applied-plan-replayed",
        None::<String>,
        state
            .runs()
            .run_that_applied_plan(&artifact.export_name, &artifact.plan_id)?
    ))
}

/// Whether another version of rivet made the plan, which may have admitted a key or counted days as this one does not.
fn sealed_elsewhere(artifact: &PlanArtifact) -> bool {
    seeded!(
        "sealed-plan-seek-unchecked",
        false,
        artifact.rivet_version != env!("CARGO_PKG_VERSION")
    )
}

/// Judges the key of a plan another version made against the source, before the run.
fn readmit_sealed(
    engines: crate::source::engine_interface::Engines,
    artifact: &PlanArtifact,
) -> Result<()> {
    if !sealed_elsewhere(artifact) {
        return Ok(());
    }
    let mut src = engines.create_source(&artifact.resolved_plan.source)?;
    crate::plan::cursor_admission::readmit_sealed_seek(
        src.as_mut(),
        &artifact.resolved_plan,
        &artifact.rivet_version,
    )
}

/// The chunks the plan was sealed with, detected again when it holds none.
fn planned_chunks(artifact: &PlanArtifact) -> ChunkSource {
    let days = matches!(&artifact.resolved_plan.strategy, ExtractionStrategy::Chunked(c) if c.by_days.is_some());
    if artifact.computed.chunk_ranges.is_empty() || days && sealed_elsewhere(artifact) {
        ChunkSource::Detect
    } else {
        ChunkSource::Precomputed(artifact.computed.chunk_ranges.clone())
    }
}

/// Print that `run_id` applied the plan already; its entry in the machine document.
fn say_already_applied(
    artifact: &PlanArtifact,
    state: &StateStore,
    run_id: &str,
) -> RunAggregateEntry {
    let metric = state.metrics().get_metric_by_run_id(run_id).ok().flatten();
    eprintln!(
        "{}",
        already_applied_report(artifact, run_id, metric.as_ref())
    );
    already_applied_entry(artifact, run_id, metric.as_ref())
}

/// Record that the plan was applied, and what its export left for the load beside the config it was planned from.
fn record_applied(
    engines: crate::source::engine_interface::Engines,
    artifact: &PlanArtifact,
    config: Option<&crate::config::Config>,
    state: &StateStore,
    summary: &summary::RunSummary,
) {
    if let Some(warning) = record_applied_plan(state, artifact, &summary.run_id) {
        log::warn!("{warning}");
    }
    let Some(config) = config else {
        return;
    };
    let planned = config
        .exports
        .iter()
        .find(|e| e.name == artifact.export_name);
    if let Some((path, export)) = artifact.config_path.as_deref().zip(planned) {
        let dir = Path::new(path).parent().unwrap_or_else(|| Path::new("."));
        record_after_run(engines, config, export, state, dir, None, summary);
    }
}

/// The document entry of a replay answered by `run_id`.
fn already_applied_entry(
    artifact: &PlanArtifact,
    run_id: &str,
    metric: Option<&ExportMetric>,
) -> RunAggregateEntry {
    RunAggregateEntry {
        export_name: artifact.export_name.clone(),
        status: "already_applied".into(),
        run_id: run_id.into(),
        answered_by_run: Some(run_id.into()),
        rows: metric.map_or(0, |m| m.total_rows),
        files: metric.map_or(0, |m| m.files_produced),
        bytes: metric.map_or(0, |m| count_u64(m.bytes_written)),
        bytes_read: metric.map_or(0, |m| count_u64(m.bytes_read)),
        duration_ms: metric.map_or(0, |m| m.duration_ms),
        mode: metric.and_then(|m| m.mode.clone()).unwrap_or_default(),
        error_message: metric
            .is_none()
            .then(|| format!("metrics row of run {run_id} is not readable")),
        skip_reason: None,
        snapshot_rows: 0,
    }
}

/// Record that `run_id` applied this plan, so a replay answers with it.
fn record_applied_plan(
    state: &StateStore,
    artifact: &PlanArtifact,
    run_id: &str,
) -> Option<String> {
    let why = match state.runs().record_applied_plan(run_id, &artifact.plan_id) {
        Ok(true) => return None,
        Ok(false) => "no run-status row".to_string(),
        Err(e) => format!("{e:#}"),
    };
    Some(format!(
        "plan '{}': could not record that run {run_id} applied plan {} ({why}); a replay of this \
         plan will extract again",
        artifact.export_name, artifact.plan_id,
    ))
}

/// The line `rivet apply` prints for a plan that run `run_id` already applied, with that run's outcome.
fn already_applied_report(
    artifact: &PlanArtifact,
    run_id: &str,
    metric: Option<&ExportMetric>,
) -> String {
    let outcome = match metric {
        Some(m) => format!(
            "{}, {} rows, {} files, {} bytes, finished {}",
            m.status, m.total_rows, m.files_produced, m.bytes_written, m.run_at
        ),
        None => "its metrics row is not readable".into(),
    };
    format!(
        "apply: plan {} of export '{}' was already applied by run {run_id} ({outcome}); nothing \
         was extracted again. To extract new data, make a new plan with `rivet plan`.",
        artifact.plan_id, artifact.export_name,
    )
}

/// Finding #17: reject — with an actionable remedy.
fn reject_unrecoverable_inline_url(artifact: &PlanArtifact) -> Result<()> {
    let source = &artifact.resolved_plan.source;

    let url_redacted = source
        .url
        .as_ref()
        .map(|u| u.expose())
        .is_some_and(|u| u.contains("REDACTED@") || crate::redact::has_keyword_password(u));
    if !url_redacted {
        return Ok(());
    }

    let has_recovery = source.url_env.is_some()
        || source.url_file.is_some()
        || source.url_secret.is_some()
        || source.password_env.is_some()
        || source.password_secret.is_some()
        || (source.host.is_some() && source.user.is_some());
    if has_recovery {
        return Ok(());
    }

    crate::rivet_bail!(
        crate::error::codes::PLAN_ARTIFACT_NO_CREDENTIALS,
        "plan '{}': source credentials were stripped from this artifact and cannot be \
         recovered at apply time — the plan was created from an inline `url:` config, whose \
         password is never persisted.\n  \
         Fix: re-plan from a config that uses `url_env: <VAR>` (or `url_file:`) so `rivet apply` \
         can resolve credentials, e.g.\n    \
         source:\n      type: {}\n      url_env: DATABASE_URL\n  \
         then `export DATABASE_URL=...` before running apply.",
        artifact.export_name,
        artifact.resolved_plan.source.source_type.label(),
    )
}

#[cfg(test)]
mod tests {
    use crate::config::{CompressionType, DestinationConfig, DestinationType, SourceConfig};
    use crate::pipeline::apply_cmd::{
        admitted_config, already_applied_entry, already_applied_report, apply_document, is_config,
        record_applied_plan, reject_unrecoverable_inline_url, run_apply_command,
    };
    use crate::plan::test_support::test_plan;
    use crate::plan::{
        ComputedPlanData, ExtractionStrategy, PlanArtifact, PlanDiagnostics, ResolvedRunPlan,
    };
    use crate::state::{CommandState, ExportMetric, StateStore};
    use chrono::{Duration, Utc};

    /// A config is told from a plan artifact by its extension, in any case.
    #[test]
    fn a_config_is_known_by_its_extension() {
        let configs = ["rivet.yaml", "a.b/rivet.yml", "RIVET.YAML", "x.Yml"];
        let others = ["plan.json", "yaml", "rivet.yaml.json", "dir.yaml/plan", ""];
        assert_eq!(configs.map(is_config), [true; 4]);
        assert_eq!(others.map(is_config), [false; 5]);
    }

    /// A sealed plan whose config does not load reads the source before it is admitted over recorded microseconds of a kept table.
    #[test]
    fn an_unloadable_plan_config_does_not_skip_the_unit_guard() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.yaml");
        let yaml = "source:\n  type: mssql\n  url: \"sqlserver://u:p@127.0.0.1:1/db\"\nexports:\n  - name: orders\n    table: orders\n    format: parquet\n    destination: { type: gcs, bucket: b, prefix: \"${fxns_unset_tag}\" }\n";
        let kept = format!("{yaml}load: {{ target: bigquery, project: p, dataset: d }}\n");
        std::fs::write(&path, &kept).unwrap();
        let mut plan = unreachable_plan();
        plan.source.source_type = crate::config::SourceType::Mssql;
        let mut artifact = fresh_artifact();
        artifact.config_path = Some(path.to_string_lossy().into_owned());
        let state = StateStore::open_in_memory().unwrap();
        assert!(
            admitted_config(
                crate::pipeline::TEST_ASSEMBLY,
                &artifact,
                &state,
                dir.path(),
                &plan
            )
            .unwrap()
            .is_none()
        );
        let columns = [crate::state::LoadSpecColumn {
            name: "at".into(),
            source_type: "time".into(),
            rivet_type: crate::types::RivetType::Time {
                unit: crate::types::TimeUnit::Microsecond,
            },
            fidelity: crate::types::TypeFidelity::Exact,
            nullable: false,
            warnings: Vec::new(),
            finer_than_microsecond: false,
            in_read_key: false,
        }];
        let key = plan.source.state_key();
        state
            .load_specs()
            .record_load_spec(&artifact.export_name, None, &key, &columns, None, "run-1")
            .unwrap();
        admitted_config(
            crate::pipeline::TEST_ASSEMBLY,
            &artifact,
            &state,
            dir.path(),
            &plan,
        )
        .expect_err("a kept table: the source is read");
        std::fs::write(&path, yaml).unwrap();
        assert!(
            admitted_config(
                crate::pipeline::TEST_ASSEMBLY,
                &artifact,
                &state,
                dir.path(),
                &plan
            )
            .unwrap()
            .is_none()
        );
    }

    /// A sealed plan whose config loads reads the source before it is admitted over recorded microseconds of its export.
    #[test]
    fn a_loadable_plan_config_meets_the_unit_guard() {
        let (yaml, _, state) = crate::pipeline::load_spec::tests::kept_microseconds();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.yaml");
        std::fs::write(&path, yaml).unwrap();
        let mut artifact = fresh_artifact();
        artifact.config_path = Some(path.to_string_lossy().into_owned());
        let plan = unreachable_plan();
        admitted_config(
            crate::pipeline::TEST_ASSEMBLY,
            &artifact,
            &state,
            dir.path(),
            &plan,
        )
        .expect_err("the source is read");
    }

    fn unreachable_plan() -> ResolvedRunPlan {
        ResolvedRunPlan {
            compression: CompressionType::Zstd,
            destination: DestinationConfig {
                destination_type: DestinationType::Local,
                path: Some("/tmp/rivet_apply_test".into()),
                ..Default::default()
            },
            source: SourceConfig {
                url: Some("postgresql://127.0.0.2:9999/nonexistent".into()),
                ..test_plan().source
            },
            ..test_plan()
        }
    }

    fn fresh_artifact() -> PlanArtifact {
        PlanArtifact::new(
            "orders".into(),
            "full".into(),
            String::new(),
            unreachable_plan(),
            ComputedPlanData {
                chunk_ranges: vec![],
                chunk_count: 0,
                cursor_snapshot: None,
                row_estimate: None,
            },
            PlanDiagnostics {
                verdict: "Efficient".into(),
                warnings: vec![],
                strategy_rationale: String::new(),
            },
        )
    }

    fn write_artifact(dir: &tempfile::TempDir, artifact: &PlanArtifact) -> String {
        let path = dir.path().join("plan.json");
        let json = artifact.to_json_pretty().expect("serialize");
        std::fs::write(&path, json).expect("write plan.json");
        path.to_str().unwrap().to_string()
    }

    /// The file `plan` writes is the one `apply` reads, and it is its owner's alone.
    #[test]
    fn a_written_plan_file_is_its_owners_and_reads_back() {
        use crate::pipeline::plan_cmd::{PlanOutputFormat, emit_artifacts};
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plan.json").to_str().unwrap().to_string();
        let to_file = PlanOutputFormat::Json(Some(path.clone()));
        let wave_of = std::collections::HashMap::new();
        emit_artifacts(&[fresh_artifact()], &to_file, false, "rivet.yaml", &wave_of).unwrap();
        assert_eq!(
            PlanArtifact::from_file(&path).unwrap().export_name,
            "orders"
        );
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn redacted_url_gate_requires_a_recovery_path() {
        let set = |url: Option<&str>,
                   url_env: Option<&str>,
                   password_env: Option<&str>,
                   host: Option<&str>,
                   user: Option<&str>| {
            let mut a = fresh_artifact();
            let s = &mut a.resolved_plan.source;
            s.url = url.map(Into::into);
            s.url_env = url_env.map(str::to_string);
            s.url_file = None;
            s.password_env = password_env.map(str::to_string);
            s.host = host.map(str::to_string);
            s.user = user.map(str::to_string);
            a
        };
        let redacted = Some("postgresql://REDACTED@h/db");

        reject_unrecoverable_inline_url(&set(
            Some("postgresql://u:p@h/db"),
            None,
            None,
            None,
            None,
        ))
        .expect("plain url is applicable");
        let err = reject_unrecoverable_inline_url(&set(redacted, None, None, None, None))
            .expect_err("stripped credentials with no recovery must refuse");
        assert!(err.to_string().contains("cannot be"), "actionable: {err:#}");
        reject_unrecoverable_inline_url(&set(redacted, Some("DB_URL"), None, None, None))
            .expect("url_env recovers");
        reject_unrecoverable_inline_url(&set(redacted, None, Some("PGPASS"), None, None))
            .expect("password_env recovers");
        reject_unrecoverable_inline_url(&set(redacted, None, None, Some("h"), Some("u")))
            .expect("host+user recovers");
        let mut a = set(redacted, None, None, None, None);
        a.resolved_plan.source.url_secret = Some("projects/p/secrets/s".into());
        reject_unrecoverable_inline_url(&a).expect("url_secret recovers");
        let mut a = set(redacted, None, None, None, None);
        a.resolved_plan.source.password_secret = Some("projects/p/secrets/s".into());
        reject_unrecoverable_inline_url(&a).expect("password_secret recovers");
        reject_unrecoverable_inline_url(&set(redacted, None, None, Some("h"), None))
            .expect_err("host without user cannot rebuild the connection");
        let masked = Some("host=h user=u password=*** dbname=d");
        let err = reject_unrecoverable_inline_url(&set(masked, None, None, None, None))
            .expect_err("a masked keyword/value password cannot authenticate");
        assert!(
            err.to_string().contains("url_env: <VAR>"),
            "names the remedy: {err:#}"
        );
        reject_unrecoverable_inline_url(&set(masked, Some("DB_URL"), None, None, None))
            .expect("url_env recovers");
        reject_unrecoverable_inline_url(&set(
            Some("host=/var/run/postgresql user=u dbname=d"),
            None,
            None,
            None,
            None,
        ))
        .expect("no password was stripped");
    }

    /// A plan past 24 h is refused STALE before it runs, its age in hours below 48 h and in days with its date from 48 h.
    #[test]
    fn stale_error_without_force_is_rejected() {
        for (hours, phrase) in [
            (25, "25 hours old".to_string()),
            (47, "47 hours old".to_string()),
            (
                48,
                format!(
                    "2 days old (created {})",
                    (Utc::now() - Duration::hours(48)).format("%Y-%m-%d")
                ),
            ),
            (
                73,
                format!(
                    "3 days old (created {})",
                    (Utc::now() - Duration::hours(73)).format("%Y-%m-%d")
                ),
            ),
        ] {
            let mut artifact = validation_refused_artifact();
            artifact.created_at = Utc::now() - Duration::hours(hours);
            let dir = tempfile::TempDir::new().unwrap();
            let path = write_artifact(&dir, &artifact);
            let err = run_apply_command(
                (&path, CommandState::of),
                crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, false, false),
                false,
                None,
                false,
                None,
                false,
            )
            .unwrap_err();
            crate::error::assert_coded(&err, "RIVET_PLAN_ARTIFACT_STALE", 5);
            let want = format!(
                "plan 'orders' is {phrase} (limit: 24 h). Regenerate with `rivet plan` or pass --force to override."
            );
            assert!(format!("{err:#}").contains(&want), "{hours} h: {err:#}");
        }
    }

    /// A plan refused by validation if it ran, so a mutant that excuses the drift fails here at once instead of connecting to an unreachable source.
    #[test]
    fn cursor_drift_detected_no_prior_state() {
        let mut artifact = validation_refused_artifact();
        artifact.computed.cursor_snapshot = Some("2025-06-01T00:00:00Z".into());
        let dir = tempfile::TempDir::new().unwrap();
        let path = write_artifact(&dir, &artifact);

        let err = run_apply_command(
            (&path, CommandState::of),
            crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, false, false),
            false,
            None,
            false,
            None,
            false,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("drifted") || msg.contains("cursor"),
            "expected cursor drift error: {msg}"
        );
        crate::error::assert_coded(&err, "RIVET_PLAN_ARTIFACT_STALE", 5);
    }

    /// The state the plan's own apply left: run `r1` finished `status`, and recorded as the plan's run when it exited 0.
    fn applied_state(dir: &tempfile::TempDir, artifact: &PlanArtifact, status: &str, exit0: bool) {
        let state = StateStore::open(dir.path().join(".rivet_state.db").to_str().unwrap()).unwrap();
        state
            .runs()
            .begin_run("r1", "orders", "file:///out", "2026-01-01T00:00:00Z")
            .unwrap();
        state
            .runs()
            .finish_run("r1", status, "2026-01-01T00:01:00Z")
            .unwrap();
        state
            .metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "orders".into(),
                run_id: "r1".into(),
                total_rows: 1000,
                status: status.into(),
                files_produced: 2,
                bytes_written: 4096,
                ..Default::default()
            })
            .unwrap();
        if exit0 {
            assert!(
                state
                    .runs()
                    .record_applied_plan("r1", &artifact.plan_id)
                    .unwrap()
            );
        }
        state.cursors().update_legacy("orders", "1010").unwrap();
    }

    /// `(run_status rows, export_metrics rows)` in the state next to the plan.
    fn state_rows(dir: &tempfile::TempDir) -> (usize, usize) {
        let state = StateStore::open(dir.path().join(".rivet_state.db").to_str().unwrap()).unwrap();
        (
            state.runs().recent_run_status(100, false).unwrap().len(),
            state.metrics().get_metrics(None, 100).unwrap().len(),
        )
    }

    /// An incremental cursor plan over `updated_at`.
    fn incremental() -> ExtractionStrategy {
        ExtractionStrategy::Incremental(crate::plan::IncrementalCursorPlan {
            primary_column: "updated_at".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        })
    }

    /// A keyset plan over `id`, continuing its stored key on a clean run when `incremental`.
    fn keyset(incremental: bool) -> ExtractionStrategy {
        ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: "id".into(),
            chunk_size: 1000,
            checkpoint: true,
            incremental,
            parallel: 1,
            key_rest: Vec::new(),
        })
    }

    /// Replayed after its own apply exited 0, a point-in-time plan answers with that run on every cycle and touches nothing.
    #[test]
    fn a_plan_that_applied_answers_every_replay_with_its_run_and_extracts_nothing() {
        for strategy in [ExtractionStrategy::Snapshot, keyset(false)] {
            let artifact = validation_refused_artifact_of(strategy.clone());
            let dir = tempfile::TempDir::new().unwrap();
            let path = write_artifact(&dir, &artifact);
            applied_state(&dir, &artifact, "success", true);
            let before = state_rows(&dir);
            for cycle in 1..=2 {
                let summary = dir.path().join(format!("replay-{cycle}.json"));
                run_apply_command(
                    (&path, CommandState::of),
                    crate::pipeline::RunOptions::apply(
                        crate::pipeline::TEST_ASSEMBLY,
                        false,
                        false,
                    ),
                    false,
                    None,
                    false,
                    Some(&summary),
                    false,
                )
                .unwrap_or_else(|e| {
                    panic!("{strategy:?}, replay {cycle}: already applied, got {e:#}")
                });
                assert_eq!(state_rows(&dir), before, "replay {cycle} wrote no run");
                let doc: serde_json::Value = serde_json::from_str(
                    &std::fs::read_to_string(&summary)
                        .unwrap_or_else(|e| panic!("{strategy:?}, replay {cycle}: {e}")),
                )
                .unwrap();
                assert_eq!(
                    doc["total_exports"], 1,
                    "{strategy:?}, replay {cycle}: {doc}"
                );
                let entry = &doc["per_export"][0];
                assert_eq!(entry["status"], "already_applied", "{strategy:?}: {entry}");
                assert_eq!(entry["answered_by_run"], "r1", "{strategy:?}: {entry}");
                assert_eq!(entry["run_id"], "r1", "{strategy:?}: {entry}");
                assert_eq!(entry["export_name"], "orders", "{strategy:?}: {entry}");
                assert_eq!(
                    (
                        entry["rows"].as_i64(),
                        entry["files"].as_i64(),
                        entry["bytes"].as_u64()
                    ),
                    (Some(1000), Some(2), Some(4096)),
                    "{strategy:?}: the answering run's counts: {entry}"
                );
            }
        }
    }

    /// One builder writes the apply document for both answers.
    #[test]
    fn the_apply_document_marks_a_replay_and_leaves_a_run_unmarked() {
        let artifact = fresh_artifact();
        let metric = ExportMetric {
            export_name: "orders".into(),
            run_id: Some("r1".into()),
            run_at: "2026-01-01T00:01:00Z".into(),
            duration_ms: 60_000,
            total_rows: 1000,
            status: "success".into(),
            mode: Some("full".into()),
            files_produced: 2,
            bytes_written: 4096,
            bytes_read: 8192,
            peak_rss_mb: None,
            error_message: None,
            tuning_profile: None,
            format: None,
            retries: 0,
            validated: None,
            schema_changed: None,
            source_type: None,
            skip_reason: None,
        };
        let started = Utc::now();
        let replay = apply_document(
            already_applied_entry(&artifact, "r1", Some(&metric)),
            started,
            &artifact,
        );
        assert_eq!(
            (
                replay.total_exports,
                replay.success_count,
                replay.failed_count,
                replay.skipped_count
            ),
            (1, 0, 0, 1)
        );
        let e = &replay.per_export[0];
        assert_eq!(e.status, "already_applied");
        assert_eq!(e.answered_by_run.as_deref(), Some("r1"));
        assert_eq!(e.run_id, "r1");
        assert_eq!(
            (e.rows, e.files, e.bytes, e.bytes_read),
            (1000, 2, 4096, 8192)
        );
        assert_eq!(
            (e.mode.as_str(), e.duration_ms, &e.error_message),
            ("full", 60_000, &None)
        );
        assert_eq!(
            (replay.total_rows, replay.total_files, replay.total_bytes),
            (1000, 2, 4096)
        );
        assert_eq!(replay.config_path, artifact.config_path);
        assert_eq!(replay.parallel_mode, "sequential");
        let json = serde_json::to_value(&replay).unwrap();
        assert_eq!(json["per_export"][0]["answered_by_run"], "r1");

        let unreadable = already_applied_entry(&artifact, "r9", None);
        assert_eq!(unreadable.status, "already_applied");
        assert_eq!(unreadable.answered_by_run.as_deref(), Some("r9"));
        assert_eq!(
            (unreadable.rows, unreadable.files, unreadable.bytes),
            (0, 0, 0)
        );
        assert_eq!(
            unreadable.error_message.as_deref(),
            Some("metrics row of run r9 is not readable")
        );

        let mut ran = already_applied_entry(&artifact, "r2", Some(&metric));
        ran.status = "success".into();
        ran.answered_by_run = None;
        let run = apply_document(ran, started, &artifact);
        assert_eq!((run.success_count, run.skipped_count), (1, 0));
        let json = serde_json::to_value(&run).unwrap();
        assert!(json["per_export"][0]["answered_by_run"].is_null(), "{json}");
        assert_eq!(json["per_export"][0]["status"], "success");
    }

    /// Replayed after its own apply exited 0, a reusable plan runs again on every cycle from the stored cursor, even when that apply moved the cursor its snapshot pinned and the plan is days old.
    #[test]
    fn a_reusable_plan_extracts_on_every_replay_from_the_stored_cursor() {
        for (strategy, snapshot) in [
            (incremental(), None),
            (incremental(), Some("1000")),
            (keyset(true), None),
        ] {
            let mut artifact = validation_refused_artifact_of(strategy.clone());
            artifact.computed.cursor_snapshot = snapshot.map(String::from);
            artifact.created_at = Utc::now() - Duration::hours(73);
            assert!(artifact.is_reusable(), "{strategy:?}");
            let dir = tempfile::TempDir::new().unwrap();
            let path = write_artifact(&dir, &artifact);
            applied_state(&dir, &artifact, "success", true);
            for cycle in 1..=2 {
                let err = run_apply_command(
                    (&path, CommandState::of),
                    crate::pipeline::RunOptions::apply(
                        crate::pipeline::TEST_ASSEMBLY,
                        false,
                        false,
                    ),
                    false,
                    None,
                    false,
                    None,
                    false,
                )
                .unwrap_err();
                assert!(
                    format!("{err:#}").contains("max_file_size cannot be used with stdout"),
                    "{strategy:?}, snapshot {snapshot:?}, replay {cycle}: the replay must run the \
                     plan, got {err:#}"
                );
            }
        }
    }

    /// A reusable plan's snapshot cursor moved by a run that did not apply it, after or without an apply of it, is refused STALE.
    #[test]
    fn a_reusable_plan_whose_cursor_another_run_moved_is_refused_stale() {
        let mut artifact = validation_refused_artifact_of(incremental());
        artifact.computed.cursor_snapshot = Some("1000".into());
        for applied_first in [false, true] {
            let dir = tempfile::TempDir::new().unwrap();
            let path = write_artifact(&dir, &artifact);
            applied_state(&dir, &artifact, "success", applied_first);
            if applied_first {
                let state =
                    StateStore::open(dir.path().join(".rivet_state.db").to_str().unwrap()).unwrap();
                state
                    .runs()
                    .begin_run("r2", "orders", "file:///out", "2026-01-02T00:00:00Z")
                    .unwrap();
                state
                    .runs()
                    .finish_run("r2", "success", "2026-01-02T00:01:00Z")
                    .unwrap();
                state.cursors().update_legacy("orders", "1020").unwrap();
            }
            let err = run_apply_command(
                (&path, CommandState::of),
                crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, false, false),
                false,
                None,
                false,
                None,
                false,
            )
            .unwrap_err();
            crate::error::assert_coded(&err, "RIVET_PLAN_ARTIFACT_STALE", 5);
            assert!(
                format!("{err:#}").contains("cursor has drifted"),
                "applied first {applied_first}: {err:#}"
            );
        }
    }

    /// A plan whose run is refused by plan validation, before it connects: proof that the replay ran it.
    fn validation_refused_artifact() -> PlanArtifact {
        validation_refused_artifact_of(ExtractionStrategy::Snapshot)
    }

    /// [`validation_refused_artifact`] with `strategy`.
    fn validation_refused_artifact_of(strategy: ExtractionStrategy) -> PlanArtifact {
        let mut plan = unreachable_plan();
        plan.strategy = strategy;
        plan.destination = DestinationConfig {
            destination_type: DestinationType::Stdout,
            ..Default::default()
        };
        plan.max_file_size_bytes = Some(1);
        let a = fresh_artifact();
        PlanArtifact::new(
            a.export_name,
            a.strategy,
            a.plan_fingerprint,
            plan,
            a.computed,
            a.diagnostics,
        )
    }

    /// The day chunks a plan of another rivet holds are read again from the source, and its key is judged before the run; a plan of this rivet keeps both.
    #[test]
    fn a_plan_of_another_rivet_reads_its_day_chunks_again() {
        use crate::pipeline::chunked::ChunkSource;
        let chunked = |by_days| {
            let mut artifact = validation_refused_artifact_of(ExtractionStrategy::Chunked(
                crate::plan::ChunkedPlan {
                    column: "at".into(),
                    chunk_size: 10,
                    chunk_count: None,
                    parallel: 1,
                    by_days,
                    checkpoint: false,
                    max_attempts: 1,
                },
            ));
            artifact.computed.chunk_ranges = vec![(1, 2)];
            artifact
        };
        for (by_days, version, again) in [
            (Some(1), "0.35.0-older", true),
            (Some(1), env!("CARGO_PKG_VERSION"), false),
            (None, "0.35.0-older", false),
        ] {
            let mut artifact = chunked(by_days);
            artifact.rivet_version = version.into();
            let detects = matches!(
                crate::pipeline::apply_cmd::planned_chunks(&artifact),
                ChunkSource::Detect
            );
            assert_eq!(detects, again, "{by_days:?} {version}");
        }
        for (version, asked) in [("0.35.0-older", true), (env!("CARGO_PKG_VERSION"), false)] {
            let mut artifact = validation_refused_artifact();
            artifact.rivet_version = version.into();
            let dir = tempfile::TempDir::new().unwrap();
            let path = write_artifact(&dir, &artifact);
            let options =
                crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, false, false);
            let err = run_apply_command(
                (&path, CommandState::of),
                options,
                false,
                None,
                false,
                None,
                false,
            )
            .unwrap_err();
            let ran = format!("{err:#}").contains("max_file_size cannot be used with stdout");
            assert_eq!(ran, !asked, "{version}: {err:#}");
        }
    }

    /// A plan whose run did not exit 0, another plan's run, and `--force` still run the plan.
    #[test]
    fn only_an_exit_zero_apply_of_the_same_plan_answers_a_replay() {
        let artifact = validation_refused_artifact();
        let ran = |err: anyhow::Error, what: &str| {
            assert!(
                format!("{err:#}").contains("max_file_size cannot be used with stdout"),
                "{what}: the replay must run the plan, got {err:#}"
            );
        };
        for (status, exit0, force) in [
            ("failed", false, false),
            ("interrupted", false, false),
            ("running", true, false),
            ("success", true, true),
        ] {
            let dir = tempfile::TempDir::new().unwrap();
            let path = write_artifact(&dir, &artifact);
            applied_state(&dir, &artifact, status, exit0);
            let err = run_apply_command(
                (&path, CommandState::of),
                crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, force, false),
                false,
                None,
                false,
                None,
                false,
            )
            .unwrap_err();
            ran(err, &format!("{status}, exit0 {exit0}, force {force}"));
        }
        let dir = tempfile::TempDir::new().unwrap();
        let path = write_artifact(&dir, &artifact);
        applied_state(&dir, &validation_refused_artifact(), "success", true);
        let err = run_apply_command(
            (&path, CommandState::of),
            crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, false, false),
            false,
            None,
            false,
            None,
            false,
        )
        .unwrap_err();
        ran(err, "another plan's run");
    }

    /// The answer names the plan, the run and that run's outcome as its metrics row holds it, and the remedy.
    #[test]
    fn the_already_applied_report_names_the_plan_the_run_its_rows_and_the_remedy() {
        let artifact = validation_refused_artifact();
        let dir = tempfile::TempDir::new().unwrap();
        applied_state(&dir, &artifact, "success", true);
        let state = StateStore::open(dir.path().join(".rivet_state.db").to_str().unwrap()).unwrap();
        let metric = state.metrics().get_metric_by_run_id("r1").unwrap();
        let line = already_applied_report(&artifact, "r1", metric.as_ref());
        let (head, tail) = line.split_once(", finished ").expect(&line);
        assert_eq!(
            head,
            format!(
                "apply: plan {} of export 'orders' was already applied by run r1 (success, 1000 \
                 rows, 2 files, 4096 bytes",
                artifact.plan_id
            )
        );
        assert!(
            tail.ends_with(
                "); nothing was extracted again. To extract new data, make a new plan with `rivet plan`."
            ),
            "{line}"
        );
        assert!(
            already_applied_report(&artifact, "r9", None)
                .contains("(its metrics row is not readable)")
        );
    }

    /// The run that applied a plan is found by it afterwards; a run id with no row is a warning, never a silent miss.
    #[test]
    fn an_exit_zero_apply_records_its_plan_and_a_missing_run_row_warns() {
        let artifact = validation_refused_artifact();
        let dir = tempfile::TempDir::new().unwrap();
        applied_state(&dir, &artifact, "success", false);
        let state = StateStore::open(dir.path().join(".rivet_state.db").to_str().unwrap()).unwrap();
        assert_eq!(
            state
                .runs()
                .run_that_applied_plan("orders", &artifact.plan_id)
                .unwrap(),
            None
        );
        assert_eq!(record_applied_plan(&state, &artifact, "r1"), None);
        assert_eq!(
            state
                .runs()
                .run_that_applied_plan("orders", &artifact.plan_id)
                .unwrap()
                .as_deref(),
            Some("r1")
        );
        let warning = record_applied_plan(&state, &artifact, "r9").expect("no row for r9");
        assert!(
            warning.contains("(no run-status row); a replay of this plan will extract again"),
            "{warning}"
        );
    }

    #[test]
    fn missing_plan_file_returns_error() {
        let err = run_apply_command(
            ("/tmp/rivet_nonexistent_xyzxyz.json", CommandState::of),
            crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, false, false),
            false,
            None,
            false,
            None,
            false,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("cannot read") || msg.contains("No such file"),
            "expected file-not-found: {msg}"
        );
    }

    #[test]
    fn corrupt_plan_file_returns_parse_error() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("plan.json");
        std::fs::write(&path, b"not valid json at all").unwrap();
        let err = run_apply_command(
            (path.to_str().unwrap(), CommandState::of),
            crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, false, false),
            false,
            None,
            false,
            None,
            false,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("invalid plan") || msg.contains("JSON") || msg.contains("expected"),
            "expected parse error: {msg}"
        );
    }

    /// Offline mirror of the live RED test `audit_apply_rejects_tampered_plan`.
    #[test]
    fn apply_rejects_tampered_base_query() {
        let artifact = fresh_artifact();
        let dir = tempfile::TempDir::new().unwrap();
        let path = write_artifact(&dir, &artifact);

        let json = std::fs::read_to_string(&path).unwrap();
        assert!(
            json.contains("SELECT 1"),
            "fixture must embed the planned base_query"
        );
        let tampered = json.replace("SELECT 1", "SELECT * FROM secrets");
        std::fs::write(&path, &tampered).unwrap();

        let err = run_apply_command(
            (&path, CommandState::of),
            crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, false, false),
            false,
            None,
            false,
            None,
            false,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("integrity check failed") && msg.contains("modified after planning"),
            "tampered plan must be rejected at the integrity gate, got: {msg}"
        );

        let err_forced = run_apply_command(
            (&path, CommandState::of),
            crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, true, false),
            false,
            None,
            false,
            None,
            false,
        )
        .unwrap_err();
        let msg_forced = format!("{err_forced:#}");
        assert!(
            msg_forced.contains("integrity check failed"),
            "--force must not bypass the integrity gate, got: {msg_forced}"
        );
    }

    #[test]
    fn a_credential_stripped_plan_and_a_pooled_artifact_are_refused_by_code() {
        let mut a = fresh_artifact();
        let s = &mut a.resolved_plan.source;
        s.url = Some("postgresql://REDACTED@h/db".into());
        s.url_env = None;
        s.url_file = None;
        s.password_env = None;
        s.host = None;
        s.user = None;
        let err = reject_unrecoverable_inline_url(&a).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_PLAN_ARTIFACT_NO_CREDENTIALS", 1);

        let dir = tempfile::TempDir::new().unwrap();
        let path = write_artifact(&dir, &fresh_artifact());
        let err = run_apply_command(
            (&path, CommandState::of),
            crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, false, false),
            false,
            Some(2),
            false,
            None,
            false,
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_OPTION_UNSUPPORTED", 1);
    }

    /// The apply-side resolver: a sealed `{date}` becomes the apply's day with the template kept as the progress identity.
    #[test]
    fn a_sealed_date_resolves_to_the_apply_day_and_a_resolved_path_is_unchanged() {
        let today = Utc::now().format("%Y-%m-%d").to_string();
        let ctx = crate::destination::placeholder::PlaceholderContext::for_today("orders");
        let mut kept = unreachable_plan();
        kept.destination.path = Some("/out/{date}".into());
        kept.resolve_destination(&ctx);
        assert_eq!(
            kept.destination.path.as_deref(),
            Some(format!("/out/{today}").as_str())
        );
        assert_eq!(
            kept.destination_written.as_deref(),
            Some("file:///out/{date}")
        );
        assert_eq!(
            kept.progress_key().landing.destination,
            "file:///out/{date}"
        );

        let mut frozen = unreachable_plan();
        frozen.destination.path = Some("/out/2001-02-03".into());
        frozen.destination_written = Some("file:///out/{date}".into());
        frozen.resolve_destination(&ctx);
        assert_eq!(frozen.destination.path.as_deref(), Some("/out/2001-02-03"));
        assert_eq!(
            frozen.destination_written.as_deref(),
            Some("file:///out/{date}")
        );

        let mut legacy = unreachable_plan();
        legacy.resolve_destination(&ctx);
        assert_eq!(
            legacy.destination.uri(),
            unreachable_plan().destination.uri()
        );
        assert_eq!(legacy.destination_written, None);
    }
}
