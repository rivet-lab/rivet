//! One export of a run: its plan, its read as a batch or a change stream, and the baseline legs of the latter.

pub(crate) mod execute;
pub(crate) mod gates;
pub(crate) mod harm;
pub(crate) mod ledger;
pub(crate) mod meta_conn;
pub(crate) mod metrics;
pub(crate) mod open_columns_check;
pub(crate) mod over;
pub(crate) mod plan_warnings;
pub(crate) mod progress;
pub(crate) mod refused;
pub(crate) mod settle;
pub(crate) mod snapshot_legs;
pub(crate) mod status;

use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::pipeline::cdc_admission::{AdmittedStream, Asker, Stream};
use crate::pipeline::finalize::{check_success_gate_for_resume, warn_if_prefix_has_completed_run};
use crate::pipeline::job::execute::{RunTail, TailPolicy, execute_resolved_plan};
use crate::pipeline::job::ledger::cdc_run_lease;
use crate::pipeline::job::meta_conn::MetaConn;
use crate::pipeline::job::plan_warnings::{log_plan_diagnostics, rerun_warning_applies};
use crate::pipeline::job::progress::reads_past_a_cursor;
use crate::pipeline::job::snapshot_legs::{
    baseline_landed, cdc_outcome_with_legs, record_snapshot_done, snapshot_legs_fan_out,
    stop_around_baseline,
};
use crate::pipeline::job::status::synthetic_failed_summary;
use crate::pipeline::sessions::RunSessions;
use crate::pipeline::summary::RunSummary;
use crate::pipeline::{
    RunOptions, cdc_job, cdc_position, cdc_release, chunked, load_spec, manifest_writer, planning,
    run,
};
use crate::plan::{ResolvedRunPlan, validate_plan};
use crate::state::{LoadLease, StateStore};
use std::path::Path;

/// Does this export bypass the batch plan/strategy machinery for the dedicated CDC runner?
fn dispatches_to_cdc_runner(mode: crate::config::ExportMode) -> bool {
    mode == crate::config::ExportMode::Cdc
}

/// Run one export and, when it delivers, record the load spec `rivet load` plans from.
pub(super) fn run_export_job(
    config_path: &str,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    opts: &RunOptions<'_>,
) -> (Result<()>, RunSummary) {
    if let Some(sessions) = opts.sessions {
        sessions.wait_no_more(1);
    }
    let recorded = load_spec::declared_overrides(config, export).and_then(|overrides| {
        load_spec::refuse_recorded_unit(
            opts.assembly(),
            config,
            export,
            state,
            config_dir,
            opts.params,
            &overrides,
        )
    });
    let (result, mut summary) = match recorded {
        Ok(()) => run_export_job_inner(config_path, config, export, state, config_dir, opts),
        Err(e) => {
            let summary = synthetic_failed_summary(&export.name, &e);
            (Err(e), summary)
        }
    };
    refused::close(
        Some(state),
        refused::Ends {
            source: &config.source,
            destination: &export.destination,
            notifications: config.notifications.as_ref(),
        },
        &result,
        &mut summary,
    );
    let delivered = seeded!(
        "unmarked-delivery-keeps-the-old-load-spec",
        result.is_ok(),
        manifest_writer::landed(&result)
    );
    if delivered {
        load_spec::record_after_run(
            opts.engines,
            config,
            export,
            state,
            config_dir,
            opts.params,
            &summary,
        );
    }
    (result, summary)
}

/// Run a CDC export's pending snapshot legs, recording each that landed; a serial run stops at the first failure.
fn run_snapshot_legs(
    config_path: &str,
    config: &Config,
    export: &ExportConfig,
    pending: &[ExportConfig],
    state: &StateStore,
    config_dir: &Path,
    opts: &RunOptions<'_>,
) -> Vec<(Result<()>, RunSummary)> {
    let engines = opts.engines;
    if snapshot_legs_fan_out(opts.parallel_snapshots, pending.len()) {
        let _flags = run::RenderFlags::set(run::multi_export_mode(), Some(true));
        let (harm, _) = run::RunHarmBracket::open(engines, &config.source);
        let legs: Vec<&ExportConfig> = pending.iter().collect();
        let (outcomes, workers) = run::run_export_pool(config_path, &legs, |synth, own| {
            let outcome = run_export_job(config_path, config, synth, own, config_dir, opts);
            if baseline_landed(&outcome.0) {
                record_snapshot_done(own, export, synth, &outcome.1);
            }
            outcome
        });
        harm.close_and_warn(run::HarmWindow::Parallel { exports: workers });
        outcomes
    } else {
        let mut done = Vec::with_capacity(pending.len());
        for synth in pending {
            let outcome = run_export_job(config_path, config, synth, state, config_dir, opts);
            if baseline_landed(&outcome.0) {
                record_snapshot_done(state, export, synth, &outcome.1);
            }
            let stop = outcome.0.is_err();
            done.push(outcome);
            if stop {
                break;
            }
        }
        done
    }
}

/// Read a change stream: its lease, its baseline legs, then the stream itself.
fn run_cdc_job(
    config_path: &str,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    opts: &RunOptions<'_>,
    sessions: &RunSessions,
) -> (Result<()>, RunSummary) {
    if let Some(msg) =
        cdc_job::cdc_ignored_run_flags_warning(&export.name, opts.validate, opts.reconcile)
    {
        log::warn!("{msg}");
    }
    let run_lease = if seeded!("cdc-run-without-lease", true, false) {
        None
    } else {
        Some(
            match cdc_run_lease(state, &export.name, &config.source.state_key()) {
                Ok(lease) => lease,
                Err(e) => {
                    let summary = synthetic_failed_summary(&export.name, &e);
                    return (Err(e), summary);
                }
            },
        )
    };
    if let Err(e) = cdc_job::claim_checkpoint(config_path, export) {
        let summary = synthetic_failed_summary(&export.name, &e);
        return (Err(e), summary);
    }
    let unrecorded = cdc_position::Unrecorded::of(config, export, state);
    let asked = sessions.asked_by_a_stream();
    let mut meta = sessions.open(&config.source).ok();
    let first_run = cdc_release::FirstRun::of(
        opts.engines,
        config,
        export,
        state,
        config_path,
        meta.as_deref_mut(),
    );
    let stream = Stream {
        engines: opts.engines,
        warehouses: opts.warehouses,
        config,
        export,
        config_path,
        kept: &asked,
    };
    let asker = Asker::of_run(opts);
    let admitted = AdmittedStream::of(stream, Some(state), meta.as_deref_mut(), asker)
        .and_then(|admitted| admitted.begin(state).map(|pending| (admitted, pending)));
    let (admitted, pending) = match admitted {
        Ok(admitted) => admitted,
        Err(e) => {
            let outcome = stop_around_baseline(stream, state, first_run, e);
            unrecorded.forget_after(state, &outcome.0);
            return outcome;
        }
    };
    let meta = sessions.lend_to_baselines(pending.len(), meta);
    let outcomes = run_snapshot_legs(
        config_path,
        config,
        export,
        &pending,
        state,
        config_dir,
        opts,
    );
    sessions.wait_no_more(pending.len().abs_diff(outcomes.len()));
    sessions.close_surplus_of(pending.len());
    let first_run = first_run.and_then(|first| first.unless_a_leg_wrote_parts(&outcomes));
    let outcome = cdc_outcome_with_legs(&export.name, outcomes, || {
        let meta = meta.or_else(|| sessions.open(&config.source).ok());
        let outcome = cdc_job::run_cdc_export(
            config,
            export,
            state,
            opts,
            &admitted,
            meta,
            run_lease.as_ref(),
        );
        cdc_job::record_file_anchor(config, export, state, config_path, &outcome.0);
        admitted.keep(state, &outcome.0);
        outcome
    });
    if run_lease.as_ref().is_none_or(LoadLease::is_held) {
        if let Some(first) = first_run {
            first.release_after(config, state, &outcome.0);
        }
        unrecorded.forget_after(state, &outcome.0);
    }
    outcome.1.emit_finished();
    outcome
}

pub fn run_export_job_inner(
    config_path: &str,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    opts: &RunOptions<'_>,
) -> (Result<()>, RunSummary) {
    let own = RunSessions::of_run(opts.assembly(), 0);
    let sessions = opts.sessions.unwrap_or(&own);
    if dispatches_to_cdc_runner(export.mode) {
        return run_cdc_job(
            config_path,
            config,
            export,
            state,
            config_dir,
            opts,
            sessions,
        );
    }
    let owned_export;
    let export = if crate::load::plan::resolved_layout(config, export, None).log_is_disposable()
        && crate::load::plan::resolved_deleted_flag(config, export, None)
    {
        let mut e = export.clone();
        e.meta_columns.deleted_flag = true;
        owned_export = e;
        &owned_export
    } else {
        export
    };
    let mut meta = MetaConn::open(sessions, &config.source);
    let probe = if config.source.columns_from_grants() {
        match meta.require() {
            Ok(src) => Some(src),
            Err(e) => {
                let summary = synthetic_failed_summary(&export.name, &e);
                return (Err(e), summary);
            }
        }
    } else {
        meta.get()
    };
    let planned = match planning::plan_batch_export(
        opts.engines,
        probe.map(|s| -> &mut dyn crate::source::Source { s }),
        config,
        export,
        config_dir,
        planning::PlanFlags::of_run(opts),
        opts.params,
    ) {
        Ok(p) => p,
        Err(e) => {
            let summary = synthetic_failed_summary(&export.name, &e);
            return (Err(e), summary);
        }
    };
    let (plan, diags) = (planned.plan, planned.diags);

    let gate = match opts.resume {
        true => check_success_gate_for_resume(config, &plan, export, state, opts.force),
        false => Ok(None),
    };
    let mut run = RunTail::of(export, config, &diags, opts);
    match gate {
        Ok(restore) => run.restore = restore,
        Err(e) => {
            let summary = synthetic_failed_summary(&export.name, &e);
            return (Err(e), summary);
        }
    }

    if rerun_warning_applies(opts.resume, opts.force, reads_past_a_cursor(state, &plan)) {
        warn_if_prefix_has_completed_run(&plan);
    }

    log::info!(
        "starting export '{}' (effective tuning: {})",
        plan.export_name,
        plan.tuning
    );

    execute_resolved_plan(
        &plan,
        state,
        TailPolicy {
            kind: "export",
            family: &export.family(),
            config_path,
            config: Some(config),
            runner_config_path: config_path,
            chunk_source: chunked::ChunkSource::Detect,
            apply_context: None,
            record_load_spec: true,
            run,
        },
        meta,
    )
}

/// Execute a pre-resolved plan with a caller-supplied `ChunkSource`.
pub(crate) fn run_export_job_with_chunk_source(
    assembly: crate::pipeline::Assembly,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    chunk_source: chunked::ChunkSource,
    config_path: &str,
    config: Option<&Config>,
    apply_context: Option<crate::pipeline::summary::ApplyContext>,
) -> (Result<()>, RunSummary) {
    let (result, mut summary) = match log_plan_diagnostics(&plan.export_name, &validate_plan(plan))
    {
        Some(err) => {
            let summary = synthetic_failed_summary(&plan.export_name, &err);
            (Err(err), summary)
        }
        None => {
            log::info!(
                "apply: starting export '{}' (tuning: {})",
                plan.export_name,
                plan.tuning
            );
            let tail = TailPolicy {
                kind: "apply",
                family: &plan.export_name,
                config_path,
                config,
                runner_config_path: "",
                chunk_source,
                apply_context,
                record_load_spec: config.is_some_and(|c| c.load.is_some()),
                run: RunTail::default(),
            };
            let sessions = RunSessions::of_run(assembly, 0);
            execute_resolved_plan(plan, state, tail, MetaConn::open(&sessions, &plan.source))
        }
    };
    let ends = refused::Ends {
        source: &plan.source,
        destination: &plan.destination,
        notifications: None,
    };
    refused::close(Some(state), ends, &result, &mut summary);
    (result, summary)
}

#[cfg(test)]
mod harm_bracket_tests;

#[cfg(test)]
mod test_support;

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::pipeline::RunOptions;
    use crate::pipeline::job::gates::resolve_final_result;
    use crate::pipeline::job::progress::{cursor_may_advance, keyset_anchor_survives};
    use crate::pipeline::job::snapshot_legs::baseline_landed;
    use crate::pipeline::job::status::report_a_stopped_delivery_failed;
    use crate::pipeline::job::test_support::{not_delivered, outcome};
    use crate::pipeline::job::{run_export_job, run_export_job_inner};
    use crate::pipeline::manifest_writer::Delivery;
    use crate::pipeline::summary::{FailedAfterDelivery, RunSummary};
    use crate::state::StateStore;

    /// The recorded-unit guard fails the run before its ledger row, and leaves one metrics row that says the run never began.
    #[test]
    fn a_recorded_unit_stops_the_run_and_its_refusal_is_recorded() {
        let (_, config, state) = crate::pipeline::load_spec::tests::kept_microseconds();
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("a.yaml").display().to_string();
        let opts = RunOptions {
            validate: false,
            reconcile: false,
            resume: false,
            force: false,
            params: None,
            parallel_snapshots: false,
            strict: false,
            engines: crate::pipeline::TEST_ENGINES,
            warehouses: crate::pipeline::TEST_ASSEMBLY.warehouses,
            split_quality: None,
            sessions: None,
        };
        let export = &config.exports[0];
        let (result, summary) =
            run_export_job(&config_path, &config, export, &state, dir.path(), &opts);
        result.expect_err("the source is read and the run stops");
        assert_eq!(
            (summary.export_name.as_str(), summary.status.as_str()),
            ("orders", "failed")
        );
        let at = crate::state::RunScope::new("orders", "pg://a/db");
        let rows = state.metrics().get_metrics(Some(at), 5).unwrap();
        let said: Vec<_> = rows
            .iter()
            .map(|m| (m.status.as_str(), m.mode.as_deref(), &m.error_message))
            .collect();
        assert_eq!(said, [("failed", Some(""), &summary.error_message)]);
        assert_eq!(state.runs().newest_run(at).unwrap(), None);
    }

    /// A stream whose source cannot be opened fails its run under its own name.
    #[test]
    fn a_stream_with_no_source_is_a_failed_run_of_that_stream() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("a.yaml").display().to_string();
        let config = Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
             exports:\n  - name: c\n    mode: cdc\n    tables: [orders]\n    format: parquet\n\
             \x20   cdc: { slot: s1 }\n    destination: { type: local, path: ./out }\n",
        )
        .unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let opts = RunOptions {
            validate: false,
            reconcile: false,
            resume: false,
            force: false,
            params: None,
            parallel_snapshots: false,
            strict: false,
            engines: crate::pipeline::TEST_ENGINES,
            warehouses: crate::pipeline::TEST_ASSEMBLY.warehouses,
            split_quality: None,
            sessions: None,
        };
        let export = &config.exports[0];
        let (result, summary) =
            run_export_job_inner(&config_path, &config, export, &state, dir.path(), &opts);
        assert!(result.is_err(), "the test engines open no source");
        assert_eq!(
            (summary.export_name.as_str(), summary.status.as_str()),
            ("c", "failed")
        );
    }

    /// A delivery whose only missing piece is `_SUCCESS`.
    fn marker_missing() -> Delivery {
        Delivery::Delivered {
            marker: crate::pipeline::manifest_writer::Marker::Missing("no `_SUCCESS`".into()),
        }
    }

    /// A run whose only missing piece is `_SUCCESS` delivered: the cursor moves, the baseline is done and the run stops by the marker's code, after every gate.
    #[test]
    fn a_delivered_run_with_a_missing_marker_moves_on_and_exits_by_code() {
        let mut summary = RunSummary::stub_for_testing("r", "orders");
        summary.status = "success".into();
        assert!(cursor_may_advance(&summary, &marker_missing()));
        assert!(!keyset_anchor_survives(
            &outcome(false, &marker_missing()),
            false
        ));
        report_a_stopped_delivery_failed(&mut summary, &Ok(()));
        assert_eq!(summary.status, "success");
        report_a_stopped_delivery_failed(&mut summary, &marker_missing().stop());
        assert_eq!(
            (summary.status.as_str(), summary.failed_after_delivery),
            ("failed", Some(FailedAfterDelivery::Marker))
        );
        let mut gated = RunSummary::stub_for_testing("r", "orders");
        gated.status = "success".into();
        report_a_stopped_delivery_failed(&mut gated, &Err(test_anyhow!("a gate")));
        assert_eq!(
            (gated.status.as_str(), gated.failed_after_delivery),
            ("failed", Some(FailedAfterDelivery::Gate))
        );
        assert_eq!(gated.error_message.as_deref(), Some("a gate"));
        let pass = || [Ok(()), Ok(()), Ok(())];
        let unmarked = resolve_final_result(false, Ok(()), &marker_missing(), pass());
        assert!(baseline_landed(&unmarked) && baseline_landed(&Ok(())));
        crate::error::assert_coded(
            &unmarked.unwrap_err(),
            "RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN",
            1,
        );
        let gates = [Ok(()), Err(test_anyhow!("a gate")), Ok(())];
        let gated = resolve_final_result(false, Ok(()), &marker_missing(), gates);
        assert_eq!(gated.as_ref().unwrap_err().to_string(), "a gate");
        let unwritten = resolve_final_result(false, Ok(()), &not_delivered(), pass());
        assert!(!baseline_landed(&gated) && !baseline_landed(&unwritten));
    }

    /// The CDC dispatch fork.
    #[test]
    fn only_cdc_mode_dispatches_to_the_cdc_runner() {
        use crate::config::ExportMode;
        use crate::pipeline::job::dispatches_to_cdc_runner;
        assert!(dispatches_to_cdc_runner(ExportMode::Cdc));
        for m in [ExportMode::Full, ExportMode::Incremental] {
            assert!(
                !dispatches_to_cdc_runner(m),
                "{m:?} is a BATCH mode and must not reach the CDC runner"
            );
        }
    }
}
