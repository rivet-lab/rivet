//! The terminal status of a run and the reason it records.

use crate::error::{FailureGroup, Result};
use crate::pipeline::manifest_writer::Delivery;
use crate::pipeline::summary::{FailedAfterDelivery, RunSummary};
use crate::pipeline::{manifest_writer, summary};
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};

/// Synthesize a stand-in `RunSummary` for failures that occur **before** a real summary can be created (plan-build errors, plan-validation rejection).
pub(crate) fn synthetic_failed_summary(export_name: &str, err: &anyhow::Error) -> RunSummary {
    let run_id = summary::fresh_run_id(export_name);
    let journal = crate::journal::RunJournal::new(&run_id, export_name);
    RunSummary {
        bytes_read: 0,
        nulled_cells: Vec::new(),
        ledger: Default::default(),
        cursor_column: None,
        cursor_low: None,
        cursor_high: None,
        from_first_key: None,
        open_mappings: None,
        streamed_columns: Default::default(),
        earlier_rows: Default::default(),
        pending_baselines: Default::default(),
        open_primary_key: None,
        open_finer_than_microsecond: Vec::new(),
        offending_value: None,
        server_context_json: None,
        key_native_type: None,
        state_backed: false,
        content_unmeetable: false,
        run_id,
        export_name: export_name.to_string(),
        status: "failed".into(),
        total_rows: 0,
        files_produced: 0,
        bytes_written: 0,
        files_committed: 0,
        adopted: Default::default(),
        duration_ms: 0,
        peak_rss_mb: 0,
        retries: 0,
        reconnects: 0,
        resumed: false,
        chunks_precomputed: false,
        validated: None,
        schema_changed: None,
        quality_passed: None,
        error_message: Some(crate::redact::coded_line(err)),
        failure: crate::error::failure_group(err),
        tuning_profile: "balanced (default)".into(),
        batch_size: 0,
        batch_size_memory_mb: None,
        format: String::new(),
        mode: String::new(),
        compression: String::new(),
        destination_uri: None,
        source_count: None,
        pg_temp_bytes_delta: None,
        skip_reason: None,
        reconciled: None,
        failed_after_delivery: None,
        told: false,
        manifest_parts: Vec::new(),
        schema_fingerprint: None,
        manifest_verification: None,
        apply_context: None,
        snapshot_legs: Vec::new(),
        column_checksums: Vec::new(),
        column_checksums_incomplete: false,
        column_checksums_short_cover: false,
        checksum_key_column: None,
        journal,
    }
}

/// May a successful run promote its status to `success`?
pub(super) fn promotes_to_success(current_status: &str) -> bool {
    current_status == "running"
}

/// Fail `summary` for the manifest gap `why`.
pub(super) fn fail_for_manifest_gap(
    summary: &mut RunSummary,
    why: &str,
    cause: Option<FailureGroup>,
) {
    summary.status = "failed".into();
    let code = crate::error::codes::DEST_MANIFEST_NOT_WRITTEN.id;
    summary.error_message = Some(format!("[{code}] {}", crate::redact::redact_secrets(why)));
    summary.failure = cause;
}

/// Record on the run why its prefix lacks a manifest (`gap`, a failed run) or only its marker (a delivery that keeps the reason).
pub(super) fn record_what_the_prefix_lacks(
    summary: &mut RunSummary,
    gap: Option<&str>,
    delivery: &Delivery,
) {
    if let Some(why) = gap {
        fail_for_manifest_gap(summary, why, delivery.failure());
    }
    if let Some(why) = delivery.marker_missing() {
        summary.error_message = Some(manifest_writer::unmarked_record(why));
        summary.failure = delivery.failure();
    }
}

/// Report the run failed to whoever watches its exit, once its state rows say it delivered and `settled` still stops it.
pub(crate) fn report_a_stopped_delivery_failed(summary: &mut RunSummary, settled: &Result<()>) {
    let Err(stop) = settled else { return };
    if summary.status == "failed" {
        return;
    }
    if manifest_writer::is_unmarked_stop(stop) {
        if seeded!("unmarked-delivery-reported-as-success", false, true) {
            summary.status = "failed".into();
            summary.failed_after_delivery = Some(FailedAfterDelivery::Marker);
        }
    } else if seeded!("stopped-delivery-reported-as-success", false, true) {
        summary.status = "failed".into();
        summary.failed_after_delivery = Some(FailedAfterDelivery::Gate);
        summary.stopped_by(stop);
    }
}

/// Keep on the record of a delivered run why `settled` stops it; a reason already there stays.
pub(super) fn keep_the_reason(summary: &mut RunSummary, settled: &Result<()>) {
    if let (Err(stop), None) = (settled, &summary.error_message) {
        summary.stopped_by(stop);
    }
}

/// Mark the run failed by `e`, logging the error with its credentials masked.
pub(super) fn mark_failed(summary: &mut RunSummary, kind: &str, e: &anyhow::Error) {
    summary.status = "failed".into();
    summary.stopped_by(e);
    let redacted = summary.error_message.as_deref().unwrap_or_default();
    log::error!(target: "rivet_pipeline::pipeline::job", "{kind} '{}' failed: {redacted}", summary.export_name);
}

/// Does the `running` marker written under `opened` survive this run with nothing replacing it?
pub(super) fn marker_outlived_its_run(
    prefix_left_alone: bool,
    opened: &str,
    finished: &str,
) -> bool {
    prefix_left_alone || opened != finished
}

/// Terminal status of a run whose runner returned Ok.
fn ok_status(skip_empty: bool, total_rows: i64, parts: usize) -> &'static str {
    if skip_empty && total_rows == 0 && parts == 0 {
        "skipped"
    } else {
        "success"
    }
}

/// Terminal status of an Ok run plus, when it was skipped, why.
fn ok_outcome(
    skip_empty: bool,
    total_rows: i64,
    parts: usize,
    strategy: &ExtractionStrategy,
) -> (&'static str, Option<String>) {
    let status = ok_status(skip_empty, total_rows, parts);
    let reason = (status == "skipped").then(|| skip_reason(awaited_column(strategy)));
    (status, reason)
}

/// The column a run with nothing new was waiting on.
fn awaited_column(strategy: &ExtractionStrategy) -> Option<&str> {
    if let ExtractionStrategy::Keyset(k) = strategy
        && k.incremental
    {
        Some(k.key_column.as_str())
    } else {
        strategy.cursor_column()
    }
}

/// Why a `skip_empty` run wrote nothing, for the summary card and metrics.
fn skip_reason(cursor_column: Option<&str>) -> String {
    match cursor_column {
        Some(col) => format!("no new rows since cursor '{col}'"),
        None => "source returned 0 rows".into(),
    }
}

/// Promote an Ok run's status to its success outcome, or mark the summary failed.
pub(super) fn settle_summary_status(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    kind: &str,
    result: &Result<()>,
) {
    match result {
        Ok(()) => {
            if promotes_to_success(&summary.status) {
                let (status, reason) = ok_outcome(
                    plan.skip_empty,
                    summary.total_rows,
                    summary.manifest_parts.len(),
                    &plan.strategy,
                );
                summary.status = status.into();
                if reason.is_some() {
                    summary.skip_reason = reason;
                    log::info!(target: "rivet_pipeline::pipeline::job",
                        "export '{}': skipped (0 rows, skip_empty=true)",
                        plan.export_name
                    );
                }
            }
        }
        Err(e) => mark_failed(summary, kind, e),
    }
}

/// The outcome of a run refused before it began.
pub(super) fn refused_to_start(
    plan: &ResolvedRunPlan,
    e: anyhow::Error,
) -> (Result<()>, RunSummary) {
    let summary = synthetic_failed_summary(&plan.export_name, &e);
    (Err(e), summary)
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job;
    use crate::pipeline::job::status::{
        fail_for_manifest_gap, keep_the_reason, synthetic_failed_summary,
    };
    use crate::pipeline::summary::RunSummary;
    use crate::plan::ExtractionStrategy;

    /// The record of a delivered run takes the reason that stops it, and never replaces one it has.
    #[test]
    fn a_stopped_delivery_keeps_its_first_reason() {
        let mut summary = RunSummary::stub_for_testing("r", "orders");
        keep_the_reason(&mut summary, &Ok(()));
        assert_eq!(summary.error_message, None);
        keep_the_reason(&mut summary, &Err(test_anyhow!("a gate")));
        keep_the_reason(&mut summary, &Err(test_anyhow!("a later gate")));
        assert_eq!(summary.error_message.as_deref(), Some("a gate"));
    }

    /// A successful run promotes ONLY the transient status it was built with.
    #[test]
    fn only_a_still_running_status_is_promoted_to_success() {
        use crate::pipeline::job::status::promotes_to_success;
        assert!(
            promotes_to_success("running"),
            "the transient status promotes"
        );
        for terminal in ["skipped", "failed", "success", "interrupted", ""] {
            assert!(
                !promotes_to_success(terminal),
                "`{terminal}` is a decided status and must not be overwritten"
            );
        }
    }

    #[test]
    fn skip_empty_skips_only_a_run_that_delivered_nothing() {
        use crate::pipeline::job::status::ok_status;
        assert_eq!(ok_status(true, 0, 0), "skipped");
        assert_eq!(
            ok_status(false, 0, 0),
            "success",
            "skip_empty off never skips"
        );
        assert_eq!(ok_status(true, 5, 1), "success", "rows were delivered");
        assert_eq!(
            ok_status(true, 0, 2),
            "success",
            "a resume re-adopted parts"
        );
        assert_eq!(
            ok_status(true, 3, 0),
            "success",
            "rows counted, no parts yet"
        );
    }

    #[test]
    fn only_a_skipped_run_carries_a_skip_reason() {
        use crate::pipeline::job::status::ok_outcome;
        let full = ExtractionStrategy::Snapshot;
        assert_eq!(
            ok_outcome(true, 0, 0, &full),
            ("skipped", Some("source returned 0 rows".to_string()))
        );
        assert_eq!(ok_outcome(true, 5, 1, &full), ("success", None));
        assert_eq!(ok_outcome(false, 0, 0, &full), ("success", None));
    }

    #[test]
    fn skip_reason_names_the_cursor_when_there_is_one() {
        use crate::pipeline::job::status::skip_reason;
        assert_eq!(
            skip_reason(Some("updated_at")),
            "no new rows since cursor 'updated_at'"
        );
        assert_eq!(skip_reason(None), "source returned 0 rows");
    }

    #[test]
    fn a_marker_outlives_a_run_that_left_the_prefix_alone_or_a_resume_under_another_id() {
        use crate::pipeline::job::status::marker_outlived_its_run;
        assert!(
            marker_outlived_its_run(true, "r2", "r2"),
            "no terminal manifest"
        );
        assert!(
            marker_outlived_its_run(false, "r2", "r1"),
            "resume wrote under r1"
        );
        assert!(
            !marker_outlived_its_run(false, "r2", "r2"),
            "terminal replaced it"
        );
    }

    #[test]
    fn a_keyset_incremental_run_waits_on_its_key_a_full_keyset_on_nothing() {
        use crate::config::IncrementalCursorMode;
        use crate::pipeline::job::status::awaited_column;
        use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, KeysetPlan};
        let keyset = |incremental| {
            ExtractionStrategy::Keyset(KeysetPlan {
                key_column: "id".into(),
                chunk_size: 10,
                checkpoint: true,
                incremental,
                parallel: 1,
                key_rest: Vec::new(),
            })
        };
        let incremental = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "updated_at".into(),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        assert_eq!(
            awaited_column(&incremental),
            Some("updated_at"),
            "the cursor it waited on"
        );
        assert_eq!(awaited_column(&keyset(true)), Some("id"));
        assert_eq!(
            awaited_column(&keyset(false)),
            None,
            "a full keyset pass awaits nothing"
        );
        assert_eq!(awaited_column(&ExtractionStrategy::Snapshot), None);
    }

    #[test]
    fn synthetic_failed_summary_fields() {
        let err = test_anyhow!("connection refused");
        let summary = synthetic_failed_summary("my_export", &err);
        assert_eq!(summary.export_name, "my_export");
        assert_eq!(summary.status, "failed");
        assert_eq!(summary.total_rows, 0);
        assert_eq!(summary.files_produced, 0);
        assert_eq!(summary.bytes_written, 0);
        assert!(
            summary
                .error_message
                .as_ref()
                .unwrap()
                .contains("connection refused")
        );
    }

    #[test]
    fn synthetic_failed_summary_run_id_contains_export_name() {
        let err = test_anyhow!("boom");
        let summary = synthetic_failed_summary("orders", &err);
        assert!(
            summary.run_id.starts_with("orders_"),
            "run_id was: {}",
            summary.run_id
        );
    }

    #[test]
    fn synthetic_failed_summary_journal_is_empty() {
        let err = test_anyhow!("boom");
        let summary = synthetic_failed_summary("orders", &err);
        assert!(summary.journal.entries.is_empty());
    }

    #[test]
    fn synthetic_failed_summary_no_quality_or_reconcile_state() {
        let err = test_anyhow!("boom");
        let summary = synthetic_failed_summary("orders", &err);
        assert!(summary.quality_passed.is_none());
        assert!(summary.reconciled.is_none());
        assert!(summary.validated.is_none());
    }

    /// A delivery that only lacks its marker keeps the reason and its status; a manifest gap fails the run.
    #[test]
    fn a_missing_marker_is_recorded_without_failing_the_delivery() {
        use crate::pipeline::manifest_writer::{Delivery, Marker, unmarked_record};
        let recorded = |gap: Option<&str>, marker: Marker| {
            let mut summary = job::RunSummary::stub_for_testing("r1", "orders");
            summary.status = "success".into();
            job::status::record_what_the_prefix_lacks(
                &mut summary,
                gap,
                &Delivery::Delivered { marker },
            );
            (summary.status, summary.error_message)
        };
        let missing = || Marker::Missing("denied".into());
        let note = Some(unmarked_record("denied"));
        assert_eq!(recorded(None, missing()), ("success".into(), note));
        assert_eq!(recorded(None, Marker::Written), ("success".into(), None));
        assert_eq!(
            recorded(Some("no manifest"), Marker::Written),
            (
                "failed".into(),
                Some("[RIVET_DEST_MANIFEST_NOT_WRITTEN] no manifest".into())
            )
        );
    }

    /// A manifest gap fails the run and carries its reason.
    #[test]
    fn a_manifest_gap_fails_the_run_with_its_reason() {
        let mut summary = RunSummary::default();
        fail_for_manifest_gap(&mut summary, "manifest gap: part 3 missing", None);
        assert_eq!(summary.status, "failed");
        assert_eq!(
            summary.error_message.as_deref(),
            Some("[RIVET_DEST_MANIFEST_NOT_WRITTEN] manifest gap: part 3 missing")
        );
    }
}
