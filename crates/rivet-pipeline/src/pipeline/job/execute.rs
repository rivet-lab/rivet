//! The one script every batch run goes through after its plan is resolved.

use std::ops::ControlFlow;

use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::journal::RunEvent;
use crate::pipeline::chunked::run_chunked_parallel_checkpoint;
use crate::pipeline::dead_parts::{publish_under_lease, settle_run_lease};
use crate::pipeline::finalize::{finalize_export, finalize_manifest, finalize_run_report};
use crate::pipeline::job::gates::{
    grade_restored, judge_reconcile, reconcile_counts, resolve_final_result, should_reconcile,
    validate_then_publish_marker, validation_gate,
};
use crate::pipeline::job::harm::{HarmBracket, run_diagnosis};
use crate::pipeline::job::ledger::{
    begin_claimed_run, ledger_finish_owned_runs, state_not_writable,
};
use crate::pipeline::job::meta_conn::MetaConn;
use crate::pipeline::job::metrics::{
    OwedRow, RunMeter, record_metrics, settled_and_recorded, warn_unstored_journal,
};
use crate::pipeline::job::open_columns_check::capture_open_forensics;
use crate::pipeline::job::over::{close_a_delivered_run, in_its_own_folder};
use crate::pipeline::job::plan_warnings::{journal_plan_warnings, plan_warnings};
use crate::pipeline::job::progress::{
    RunOutcome, commit_baselines_of_a_clean_run, refuse_an_empty_read_of_a_refilled_source,
    settle_anchor, settle_incremental_cursor,
};
use crate::pipeline::job::status::{
    fail_for_manifest_gap, keep_the_reason, mark_failed, marker_outlived_its_run,
    record_what_the_prefix_lacks, refused_to_start, report_a_stopped_delivery_failed,
    settle_summary_status,
};
use crate::pipeline::open_columns::{TypesFrom, judge_open_columns, read_tells_types};
use crate::pipeline::restore::Restore;
use crate::pipeline::single::{refuse_a_cursor_past_the_manifest, run_with_reconnect};
use crate::pipeline::stored_progress::AdmittedProgress;
use crate::pipeline::summary::RunSummary;
use crate::pipeline::unit_driver::runner_of;
use crate::pipeline::{BatchRunner, RunOptions, chunked, finalize, frame, incarnation, run};
use crate::plan::ResolvedRunPlan;
use crate::state::{ProgressClaim, StateStore};

/// What a caller of [`execute_resolved_plan`] decides about the run around the read (ADR-0028).
pub(super) struct TailPolicy<'a> {
    /// "export" | "apply" — log prefixes, manifest kind, report kind.
    pub(super) kind: &'static str,
    /// Ledger/manifest family.
    pub(super) family: &'a str,
    /// Where the run report lands.
    pub(super) config_path: &'a str,
    /// The config the export is declared in; an apply that cannot read it has none.
    pub(super) config: Option<&'a Config>,
    /// What the runners receive as their config-path argument.
    pub(super) runner_config_path: &'a str,
    pub(super) chunk_source: chunked::ChunkSource,
    /// Apply-only provenance recorded on the summary.
    pub(super) apply_context: Option<crate::pipeline::summary::ApplyContext>,
    /// Whether the config has a `load:` block.
    pub(super) record_load_spec: bool,
    /// What `rivet run` adds; an apply runs with none of it.
    pub(super) run: RunTail<'a>,
}

/// What only `rivet run` does around the read.
#[derive(Default)]
pub(super) struct RunTail<'a> {
    /// The name the config gives the export, where a partition or a key window runs under its own.
    configured_as: Option<String>,
    /// Whether `--reconcile` counts the source ([`reconcile_counts`]).
    allow_reconcile: bool,
    notifications: Option<&'a crate::config::NotificationsConfig>,
    /// Plan (rule, message) warnings journaled as `PlanWarning` events.
    plan_warnings: Vec<(String, String)>,
    /// `--strict`: a lossy or unsupported column refuses the run; apply warns.
    strict: bool,
    /// `--force`: a `--resume` with no chunk run to continue runs as a plain run.
    force: bool,
    /// The snapshot leg of a change-stream export.
    cdc_leg: bool,
    /// The gone parts of a finished run `--resume` reads again first.
    pub(super) restore: Option<Restore>,
    /// The quality measurements the units of a split export share.
    split_quality: Option<&'a crate::pipeline::quality_readback::SplitQuality>,
}

impl<'a> RunTail<'a> {
    /// What `opts` and the config of `export` ask of the run, with the warnings of its plan.
    pub(super) fn of(
        export: &ExportConfig,
        config: &'a Config,
        diags: &[crate::plan::validate::Diagnostic],
        opts: &RunOptions<'a>,
    ) -> Self {
        Self {
            configured_as: Some(export.configured_as().to_string()),
            allow_reconcile: reconcile_counts(export),
            notifications: config.notifications.as_ref(),
            plan_warnings: plan_warnings(diags),
            strict: opts.strict,
            force: opts.force,
            cdc_leg: seeded!(
                "column-grants-snapshot-leg-denial-read-as-a-stale-plan",
                false,
                export.snapshot_parent.is_some()
            ),
            restore: None,
            split_quality: opts.split_quality,
        }
    }

    /// What the runner of `plan` reads from: the config, the export's name there (an apply has only the plan's own) and its chunks.
    fn source_of<'n>(
        &'n self,
        config: &'n str,
        chunks: chunked::ChunkSource,
        plan: &'n ResolvedRunPlan,
    ) -> ((&'n str, &'n str), chunked::ChunkSource) {
        let name = self.configured_as.as_deref();
        ((config, name.unwrap_or(&plan.export_name)), chunks)
    }
}

/// What a run holds before it reads: its progress, its lease, and the plan of a recovered checkpoint run.
type Claim<'s> = (
    AdmittedProgress<'s>,
    crate::state::LoadLease<'s>,
    Option<ResolvedRunPlan>,
);

/// The export's run lease and progress claim, with the plan of a checkpoint run recovered from a dead one; the run copy and `_SUCCESS` earlier runs left missing are written first, because this run replaces the `manifest.json` that names them.
fn claim_export_run<'s>(
    warehouses: crate::load::target::Warehouses,
    state: &'s StateStore,
    plan: &ResolvedRunPlan,
    tail: &TailPolicy<'_>,
) -> Result<Claim<'s>> {
    let lease =
        chunked::claim_run(state, plan).map_err(|e| match crate::error::named_code(&e) {
            Some(_) => e,
            None => state_not_writable(&plan.export_name, &e),
        })?;
    let claim = state.progress().claim(plan.progress_key())?;
    let progress = AdmittedProgress::of(state, tail.config, plan, claim)?;
    let recovered = chunked::recover_checkpoint_run(plan, &progress, tail.run.force)?;
    let marked = finalize::mark_unmarked_runs(state, plan, tail.family);
    finalize::may_replace_the_manifest(&plan.export_name, &marked)?;
    seeded!(
        "published-run-is-continued",
        (),
        seeded!(
            "finished-run-continued",
            (),
            close_a_delivered_run(warehouses, state, plan, tail.family, &progress)?
        )
    );
    let recovered = match recovered {
        Some(recovered) => Some(recovered),
        None => in_its_own_folder(state, plan, tail.family, &progress)?,
    };
    Ok((progress, lease, recovered))
}

/// [`claim_export_run`], then the gone parts of finished runs read again under that claim and graded; the told summary where the run ends with them, else the claim, once the destination names a delivery up to its stored cursor.
fn claim_and_restore<'s>(
    state: &'s StateStore,
    plan: &ResolvedRunPlan,
    tail: &TailPolicy<'_>,
    meta: &mut MetaConn<'_>,
) -> Result<ControlFlow<Box<RunSummary>, Claim<'s>>> {
    let claim = claim_export_run(meta.warehouses(), state, plan, tail)?;
    if let Some(restore) = &tail.run.restore {
        let mut summary = OwedRow::none_for(plan);
        let goes_on = restore.goes_on();
        let count = should_reconcile(tail.run.allow_reconcile, plan.reconcile, goes_on);
        restore.before_run(
            meta.assembly(),
            state,
            plan,
            &claim.1,
            &mut summary,
            &mut |own, m, graded| grade_restored(own, count, m, meta, graded),
        )?;
        if !goes_on {
            return told_restore(meta.warehouses(), plan, tail, summary);
        }
    }
    let (progress, _, recovered) = &claim;
    seeded!(
        "cursor-past-manifest-continued",
        (),
        refuse_a_cursor_past_the_manifest(recovered.as_ref().unwrap_or(plan), progress)?
    );
    Ok(ControlFlow::Continue(claim))
}

/// The end of a run that only restored: its `--validate` verdict, then its `summary` printed, reported and notified.
fn told_restore<C>(
    warehouses: crate::load::target::Warehouses,
    plan: &ResolvedRunPlan,
    tail: &TailPolicy<'_>,
    mut summary: RunSummary,
) -> Result<ControlFlow<Box<RunSummary>, C>> {
    if plan.validate {
        summary.validated = Some(true);
        finalize::finalize_validate_manifest(warehouses, plan, &mut summary, tail.kind);
        validation_gate(&summary)?;
    }
    summary.print();
    finalize_run_report(tail.config_path, &summary, tail.kind);
    crate::notify::maybe_send(tail.run.notifications, &summary);
    summary.told = true;
    Ok(ControlFlow::Break(Box::new(summary)))
}

/// Run `plan` on the batch runner its strategy dispatches to.
fn run_batch_runner(
    (state, types): (&StateStore, TypesFrom<'_>),
    progress: &AdmittedProgress<'_>,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    ((config_path, configured_as), chunk_source): ((&str, &str), chunked::ChunkSource),
    meta: &mut MetaConn<'_>,
) -> Result<()> {
    let sessions = meta.sessions;
    match runner_of(plan) {
        BatchRunner::ChunkedParallelCheckpoint => {
            sessions.close_unwanted();
            run_chunked_parallel_checkpoint(
                config_path,
                state,
                plan,
                summary,
                chunk_source,
                meta,
                progress,
            )
        }
        BatchRunner::ChunkedParallel => {
            sessions.close_unwanted();
            chunked::run_chunked_parallel(
                sessions.engines(),
                state,
                plan,
                summary,
                chunk_source,
                meta,
            )
        }
        BatchRunner::Single
        | BatchRunner::ChunkedSequential
        | BatchRunner::ChunkedSequentialCheckpoint
        | BatchRunner::KeysetSequential
        | BatchRunner::KeysetParallel => run_with_reconnect(
            meta,
            (state, types),
            progress,
            plan,
            summary,
            (config_path, configured_as),
            chunk_source,
        ),
    }
}

/// A failed read: its records are finalized and its error keeps its own code.
fn failed_read(
    e: anyhow::Error,
    plan: &ResolvedRunPlan,
    cdc_leg: bool,
    meta: &MetaConn<'_>,
    summary: &mut RunSummary,
) -> anyhow::Error {
    finalize::finalize_export_records(summary);
    coded_read_failure(e, plan, cdc_leg, meta)
}

/// `e` with the code of a revoked column or a missing relation where the read failed for one.
fn coded_read_failure(
    e: anyhow::Error,
    plan: &ResolvedRunPlan,
    cdc_leg: bool,
    meta: &MetaConn<'_>,
) -> anyhow::Error {
    let e = crate::source::column_grants::code_a_revoked_column(
        e,
        &plan.export_name,
        meta.engines().grants_of(&plan.source),
        cdc_leg,
    );
    crate::source::code_a_missing_relation(
        e,
        &plan.export_name,
        plan.source_table.as_deref(),
        Some(&plan.base_query),
    )
}

/// The refusals a run meets after its record is opened and before it reads, a binding question its source did not answer among them; else where its types come from.
fn refused_before_reading<'a>(
    plan: &ResolvedRunPlan,
    state: &'a StateStore,
    summary: &mut RunSummary,
    (strict, engines): (bool, crate::source::engine_interface::Engines),
    unresolved: Option<anyhow::Error>,
    asked: incarnation::Asked,
) -> Result<TypesFrom<'a>> {
    let answered = asked.told_to(summary);
    let types = if read_tells_types(plan) {
        TypesFrom::the_read(state, strict, engines)
    } else {
        judge_open_columns(plan, state, summary, (strict, engines), unresolved)?;
        TypesFrom::Question
    };
    frame::RunnerFrame::refuse_cross_shape_prefix(plan)?;
    answered.map(|()| types)
}

/// What the manifest write left behind, and the run's result after it.
struct Published {
    finalized: finalize::Finalized,
    result: Result<()>,
    data_complete: bool,
}

impl Published {
    /// A run that wrote no manifest.
    fn nothing(result: Result<()>, data_complete: bool) -> Self {
        Self {
            finalized: finalize::Finalized::nothing_written(),
            result,
            data_complete,
        }
    }
}

/// Write the run's manifest while it still holds its lease; without one nothing is written, and a lease lost here fails the run.
fn publish_manifest(
    lease: Option<&crate::state::LoadLease<'_>>,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    (family, kind): (&str, &str),
    (result, data_complete): (Result<()>, bool),
) -> Published {
    let Some(lease) = lease else {
        return Published::nothing(result, data_complete);
    };
    match publish_under_lease(lease, state, plan, &summary.run_id, || {
        finalize_manifest(plan, family, state, summary, kind)
    }) {
        Ok(finalized) => Published {
            finalized,
            result,
            data_complete,
        },
        Err(lost) => {
            if result.is_ok() {
                mark_failed(summary, kind, &lost);
            }
            Published::nothing(result.and(Err(lost)), false)
        }
    }
}

/// `plan` bound to what its source finds now; the error is a plan that still names a partition token, or a listing that failed.
fn admitted_and_bound(
    plan: &ResolvedRunPlan,
    meta: &mut MetaConn<'_>,
    config_path: &str,
) -> Result<incarnation::Bound> {
    match unexpanded_partition_error(plan)
        .filter(|_| seeded!("apply-skips-partition-expansion", false, true))
    {
        Some(e) => Err(e),
        None => incarnation::bound_for_the_run(plan, meta, config_path),
    }
}

/// A run whose manifest is written and whose journal is closed.
struct EndedRun<'r> {
    state: &'r StateStore,
    plan: &'r ResolvedRunPlan,
    progress: &'r ProgressClaim<'r>,
    config_path: &'r str,
    kind: &'static str,
    notifications: Option<&'r crate::config::NotificationsConfig>,
}

impl EndedRun<'_> {
    /// Advance the stored progress, grade the run (its own error first, then the gates), store the metrics, and only then print, report and notify the graded outcome.
    fn settle(
        &self,
        owed: OwedRow,
        summary: &mut RunSummary,
        outcome: &RunOutcome<'_>,
        (reconcile_gate, result): (Result<()>, Result<()>),
    ) -> Result<()> {
        let (delivery, kind) = (outcome.delivery, self.kind);
        let late_gap: Option<&str> =
            seeded!("journal-manifest-gap", delivery.not_delivered(), None);
        if let Some(why) = late_gap {
            fail_for_manifest_gap(summary, why, delivery.failure());
        }
        let cursor_gate = settle_incremental_cursor(self.state, self.plan, summary, delivery, kind);
        let anchor_gate = settle_anchor(
            self.state,
            self.progress,
            self.plan,
            &summary.run_id,
            outcome,
        );
        let gates = [
            validation_gate(summary),
            reconcile_gate,
            cursor_gate,
            anchor_gate,
        ];
        let settled = resolve_final_result(outcome.failed, result, delivery, gates);
        keep_the_reason(summary, &settled);
        let recorded = record_metrics(owed, self.state, summary, self.plan);
        let settled = settled_and_recorded(settled, recorded, summary, kind);
        commit_baselines_of_a_clean_run(self.state, summary, &settled);
        report_a_stopped_delivery_failed(summary, &settled);
        summary.print();
        finalize_run_report(self.config_path, summary, kind);
        crate::notify::maybe_send(self.notifications, summary);
        summary.told = true;
        settled
    }
}

/// Run the plan's runner once `gate` lets it, under the run's lease; the result, and whether the lease was lost.
fn read_the_source(
    gate: Result<TypesFrom<'_>>,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    (progress, lease): (&AdmittedProgress<'_>, &crate::state::LoadLease<'_>),
    summary: &mut RunSummary,
    source: ((&str, &str), chunked::ChunkSource),
    meta: &mut MetaConn<'_>,
) -> (Result<()>, bool) {
    let result = gate
        .and_then(|types| run_batch_runner((state, types), progress, plan, summary, source, meta));
    let settled = settle_run_lease(result, lease, state, plan, &summary.run_id);
    let lease_lost = settled.lost();
    let result = settled.into_result().and_then(|()| {
        refuse_an_empty_read_of_a_refilled_source(state, plan, progress, summary, meta)
    });
    (result, lease_lost)
}

/// THE post-plan execution script, written once.
pub(super) fn execute_resolved_plan(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    tail: TailPolicy<'_>,
    mut meta: MetaConn<'_>,
) -> (Result<()>, RunSummary) {
    let bound = match admitted_and_bound(plan, &mut meta, tail.config_path) {
        Ok(bound) => bound,
        Err(e) => return refused_to_start(plan, e),
    };
    let plan = bound.plan.as_ref().unwrap_or(plan);
    let claimed = claim_and_restore(state, plan, &tail, &mut meta);
    let (progress, run_lease, recovered) = match claimed {
        Ok(ControlFlow::Continue(claim)) => claim,
        Ok(ControlFlow::Break(ended)) => return (Ok(()), *ended),
        Err(e) => return refused_to_start(plan, e),
    };
    let plan = recovered.as_ref().unwrap_or(plan);
    let meter = RunMeter::running();
    let (owed, mut summary) = OwedRow::opened(plan);
    summary.apply_context = tail.apply_context;
    if let Err(e) = begin_claimed_run(state, plan, tail.family, &summary.run_id, &progress) {
        meter.sampler.stop();
        return refused_to_start(plan, e);
    }
    let ledger_run_id = summary.run_id.clone();
    let cause = capture_open_forensics(plan, state, &mut summary, tail.record_load_spec, &mut meta);

    let harm = HarmBracket::open_on(meta.get());
    let run = &tail.run;
    journal_plan_warnings(&mut summary, &run.plan_warnings);

    let judging = (run.strict, meta.engines());
    let gate = refused_before_reading(plan, state, &mut summary, judging, cause, bound.asked);
    let source = run.source_of(tail.runner_config_path, tail.chunk_source, plan);
    let claimed = (&progress, &run_lease);
    let (result, lease_lost) =
        read_the_source(gate, state, plan, claimed, &mut summary, source, &mut meta);
    let data_complete = result.is_ok();
    let result = result
        .map_err(|e| failed_read(e, plan, run.cdc_leg, &meta, &mut summary))
        .and_then(|()| finalize_export(plan, Some(state), run.split_quality, &mut summary));

    meter.record_on(plan, &mut summary);
    let harm_delta_vec = harm.close_on_meta(&mut meta, state, &mut summary);
    let failed = result.is_err();
    settle_summary_status(plan, &mut summary, tail.kind, &result);

    if let Some(line) = run_diagnosis(&summary, &harm_delta_vec, run::multi_export_concurrent()) {
        log::warn!(target: "rivet_pipeline::pipeline::job", "{line}");
    }

    let reconcile_gate = match should_reconcile(run.allow_reconcile, plan.reconcile, failed) {
        true => judge_reconcile(plan, &mut summary, &mut meta, tail.kind),
        false => Ok(()),
    };

    let published = publish_manifest(
        (!lease_lost).then_some(&run_lease),
        state,
        plan,
        &mut summary,
        (tail.family, tail.kind),
        (result, data_complete),
    );
    let finalized = published.finalized;
    if marker_outlived_its_run(finalized.left_alone, &ledger_run_id, &summary.run_id) {
        finalize::retire_running_marker(plan, &ledger_run_id);
    }
    let delivery = validate_then_publish_marker(
        meta.warehouses(),
        plan,
        &mut summary,
        finalized.delivery,
        tail.kind,
    );
    let early_gap: Option<&str> = seeded!("journal-manifest-gap", None, delivery.not_delivered());
    record_what_the_prefix_lacks(&mut summary, early_gap, &delivery);

    summary.journal.record(RunEvent::RunCompleted {
        status: summary.status.clone(),
        error_message: summary.error_message.clone(),
        duration_ms: summary.duration_ms,
    });

    let journaled = state.journals().store_journal(&summary.journal);
    warn_unstored_journal(journaled, &summary, tail.kind);
    ledger_finish_owned_runs(state, &plan.export_name, &ledger_run_id, &summary);
    let outcome = RunOutcome::of(&published.result, published.data_complete, &delivery);
    let ended = EndedRun {
        state,
        plan,
        progress: &progress,
        config_path: tail.config_path,
        kind: tail.kind,
        notifications: run.notifications,
    };
    let gates = (reconcile_gate, published.result);
    let final_result = ended.settle(owed, &mut summary, &outcome, gates);
    (meta.handed_back(final_result), summary)
}

/// Why `plan` cannot be executed when its destination still holds the `{partition}` token.
pub(crate) fn unexpanded_partition_error(plan: &ResolvedRunPlan) -> Option<anyhow::Error> {
    let dest = &plan.destination;
    [dest.path.as_deref(), dest.prefix.as_deref()]
        .into_iter()
        .flatten()
        .any(|s| s.contains("{partition}"))
        .then(|| {
            crate::error::coded(
                crate::error::codes::PLAN_PARTITION_TOKEN_UNEXPANDED,
                format!(
                    "export '{}': the destination still holds the `{{partition}}` token: a \
                 `partition_by` export is expanded into one export per partition when the config \
                 runs, and this plan was built without that expansion — a sealed `rivet plan` \
                 artifact cannot carry it, and a destination that names `{{partition}}` without \
                 `partition_by:` has nothing to expand. Run the config instead: `rivet apply \
                 <config.yaml>` or `rivet run --config <config.yaml>`; without `partition_by:`, \
                 remove the token.",
                    plan.export_name
                ),
            )
        })
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job::execute::{
        RunTail, TailPolicy, execute_resolved_plan, refused_before_reading,
        unexpanded_partition_error,
    };
    use crate::pipeline::job::meta_conn::{MetaConn, test_sessions};
    use crate::pipeline::sessions::RunSessions;
    use crate::pipeline::summary::RunSummary;
    use crate::pipeline::{chunked, incarnation};
    use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
    use crate::state::StateStore;

    /// A plan with the `{partition}` token left in its path or prefix is refused before any state is written.
    #[test]
    fn a_plan_with_an_unexpanded_partition_token_is_refused_before_any_write() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let config = dir.path().join("rivet.yaml").to_string_lossy().into_owned();
        let expanded = crate::plan::test_support::test_plan();
        assert!(unexpanded_partition_error(&expanded).is_none());
        let mut unexpanded = expanded.clone();
        unexpanded.destination.prefix = Some("x/{partition}".into());
        let err = unexpanded_partition_error(&unexpanded).unwrap();
        crate::error::assert_coded(&err, "RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED", 1);
        for in_prefix in [false, true] {
            let mut plan = expanded.clone();
            let template = format!("{}/{{partition}}", dir.path().display());
            if in_prefix {
                plan.destination.prefix = Some(template);
            } else {
                plan.destination.path = Some(template);
            }
            let (result, summary) = execute_resolved_plan(
                &plan,
                &state,
                TailPolicy {
                    kind: "apply",
                    family: "orders",
                    config_path: &config,
                    config: None,
                    runner_config_path: "",
                    chunk_source: chunked::ChunkSource::Detect,
                    apply_context: None,
                    record_load_spec: false,
                    run: RunTail::default(),
                },
                MetaConn::open(test_sessions(), &plan.source),
            );
            assert_eq!(
                result.unwrap_err().to_string(),
                "export 'orders': the destination still holds the `{partition}` token: a \
                 `partition_by` export is expanded into one export per partition when the config \
                 runs, and this plan was built without that expansion — a sealed `rivet plan` \
                 artifact cannot carry it, and a destination that names `{partition}` without \
                 `partition_by:` has nothing to expand. Run the config instead: `rivet apply \
                 <config.yaml>` or `rivet run --config <config.yaml>`; without `partition_by:`, \
                 remove the token."
            );
            assert_eq!(summary.status, "failed");
            assert!(
                !dir.path().join("{partition}").exists(),
                "a refused plan creates nothing at the destination"
            );
        }
    }

    /// A run carries what the command line asks and the name the config gives the export, also for a key window named after it.
    #[test]
    fn a_run_keeps_its_options_and_the_name_in_the_config() {
        let config = crate::config::Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\nexports:\n  \
             - name: orders\n    table: orders\n    format: parquet\n    \
             destination: { type: local, path: out }\n",
        )
        .unwrap();
        let mut export = config.exports[0].clone();
        export.split = Some(crate::config::SplitSynth {
            parent: "orders".into(),
            key_column: "id".into(),
            lo: None,
            hi: Some("9".into()),
        });
        export.name = "orders#0".into();
        let mut plan = crate::plan::test_support::test_plan();
        plan.export_name = "applied".into();
        let named = |tail: &RunTail<'_>| {
            let detect = chunked::ChunkSource::Detect;
            let ((config, name), _) = tail.source_of("c.yaml", detect, &plan);
            format!("{config} {name}")
        };
        for force in [false, true] {
            let opts =
                crate::pipeline::RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, force, false);
            let tail = RunTail::of(&export, &config, &[], &opts);
            assert_eq!(named(&tail), "c.yaml orders");
            assert_eq!(tail.force, force);
        }
        assert_eq!(named(&RunTail::default()), "c.yaml applied");
    }

    /// A run whose source cannot be reached ends FAILED.
    #[test]
    fn an_unreachable_source_fails_the_run_and_its_summary() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::plan::test_support::test_plan();
        plan.destination.path = Some(dir.path().to_string_lossy().into_owned());
        let state = StateStore::open_in_memory().unwrap();
        let config = dir.path().join("rivet.yaml").to_string_lossy().into_owned();
        let (result, summary) = execute_resolved_plan(
            &plan,
            &state,
            TailPolicy {
                kind: "export",
                family: "orders",
                config_path: &config,
                config: None,
                runner_config_path: &config,
                chunk_source: chunked::ChunkSource::Detect,
                apply_context: None,
                record_load_spec: false,
                run: RunTail::default(),
            },
            MetaConn::open(test_sessions(), &plan.source),
        );
        assert!(result.is_err(), "nothing listens on 127.0.0.1:9999");
        assert_eq!(summary.status, "failed");
        assert_eq!(summary.export_name, "orders");
    }

    /// A run reads over the connection it asks its questions on and leaves it to the next export; one that fails leaves none.
    #[test]
    fn only_a_run_that_delivers_leaves_its_connection_to_the_next() {
        use crate::source::catalog::scripted::ScriptedSource;
        for (delivers, left) in [(true, 1), (false, 0)] {
            let dir = tempfile::tempdir().unwrap();
            let mut plan = crate::plan::test_support::test_plan();
            plan.destination.path = Some(dir.path().to_string_lossy().into_owned());
            plan.tuning.max_retries = 0;
            plan.export_name = format!("leaves_{left}");
            let state = StateStore::open_in_memory().unwrap();
            let config = dir.path().join("rivet.yaml").to_string_lossy().into_owned();
            let sessions = RunSessions::of_run(crate::pipeline::TEST_ASSEMBLY, 2);
            let src = ScriptedSource::default();
            sessions.keep(Box::new(match delivers {
                true => src.export_with(|_, _| Ok(())),
                false => src,
            }));
            let (result, _) = execute_resolved_plan(
                &plan,
                &state,
                TailPolicy {
                    kind: "export",
                    family: "orders",
                    config_path: &config,
                    config: None,
                    runner_config_path: &config,
                    chunk_source: chunked::ChunkSource::Detect,
                    apply_context: None,
                    record_load_spec: false,
                    run: RunTail::default(),
                },
                MetaConn::open(&sessions, &plan.source),
            );
            assert_eq!(result.is_ok(), delivers, "{result:?}");
            let reopened = (0..3).filter(|_| sessions.open(&plan.source).is_ok());
            assert_eq!(reopened.count(), left);
        }
    }

    /// A source that did not say which tables it reads refuses the run before a row is read.
    #[test]
    fn a_run_whose_tables_are_not_known_reads_nothing() {
        let mut plan = crate::plan::test_support::test_plan();
        let state = StateStore::open_in_memory().unwrap();
        let refused = |plan: &ResolvedRunPlan, asked| {
            refused_before_reading(
                plan,
                &state,
                &mut RunSummary::new(plan),
                (false, crate::pipeline::TEST_ENGINES),
                None,
                asked,
            )
        };
        assert!(refused(&plan, Default::default()).is_ok());
        plan.source.source_type = crate::config::SourceType::Postgres;
        plan.base_query = crate::sql::Statement::in_test("SELECT * FROM orders");
        plan.source.url = Some("postgresql://nobody@127.0.0.1:1/x".into());
        plan.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: "id".into(),
            chunk_size: 10,
            checkpoint: true,
            incremental: false,
            parallel: 0,
            key_rest: Vec::new(),
        });
        let mut meta = MetaConn::empty(&plan.source);
        let bound = incarnation::bound_for_the_run(&plan, &mut meta, "c.yaml");
        assert!(refused(&plan, bound.unwrap().asked).is_err());
    }
}
