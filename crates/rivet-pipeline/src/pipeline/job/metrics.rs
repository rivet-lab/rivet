//! What one run measured, and the metrics row it is stored in.

use crate::config::SourceType;
use crate::error::Result;
use crate::pipeline::job::open_columns_check::key_descriptor_json;
use crate::pipeline::job::status::promotes_to_success;
use crate::pipeline::manifest_writer::landed;
use crate::pipeline::nulled_dates::zero_date_warning;
use crate::pipeline::summary::RunSummary;
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::scalar::to_i64;
use crate::state::StateStore;

/// The final metrics row a run owes from its start: [`RunSummary::owing`] asks for it, [`record_metrics`] takes it, and only this directory makes one.
#[must_use]
pub(crate) struct OwedRow(());

impl OwedRow {
    /// The final row a run of `plan` that starts now owes, and the summary it is written from.
    pub(super) fn opened(plan: &ResolvedRunPlan) -> (Self, RunSummary) {
        let owed = Self(());
        let summary = RunSummary::owing(plan, &owed);
        (owed, summary)
    }

    /// A summary that tells of runs already recorded: no part is recorded under it, so it owes no row.
    pub(crate) fn none_for(plan: &ResolvedRunPlan) -> RunSummary {
        Self::opened(plan).1
    }

    /// The row of a test's run.
    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self(())
    }
}

/// Do `work` as a run recorded in `mode`, and store the final row of that run however `work` ends.
pub(crate) fn recorded(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    mode: &str,
    work: impl FnOnce(&mut RunSummary) -> Result<()>,
) -> Result<()> {
    let meter = RunMeter::running();
    let (owed, mut summary) = OwedRow::opened(plan);
    summary.mode = mode.to_string();
    let done = work(&mut summary);
    meter.record_on(plan, &mut summary);
    if let Err(e) = &done {
        summary.stopped_by(e);
    }
    if !landed(&done) {
        summary.status = "failed".into();
    } else if promotes_to_success(&summary.status) {
        summary.status = "success".into();
    }
    if seeded!("repair-row-left-open", true, false) {
        return done;
    }
    let stored = record_metrics(owed, state, &summary, plan);
    settled_and_recorded(done, stored, &summary, mode)
}

/// Store the `export_metrics` row of the finished run.
pub(super) fn record_metrics(
    _owed: OwedRow,
    state: &StateStore,
    summary: &RunSummary,
    plan: &ResolvedRunPlan,
) -> Result<()> {
    state
        .metrics()
        .record_metric_full(&build_metric_row(summary, plan)?)
}

/// Assemble the full `export_metrics` row (v9) from the finished run summary + plan.
pub(crate) fn build_metric_row(
    summary: &RunSummary,
    plan: &ResolvedRunPlan,
) -> Result<crate::state::MetricRow> {
    let rows = |chunk_size: usize| {
        i64::try_from(chunk_size).map_err(|_too_big| {
            crate::error::coded(
                crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
                format!("chunk_size {chunk_size} is past the largest count a run record holds"),
            )
        })
    };
    let (chunk_size, parallel) = if let ExtractionStrategy::Chunked(cp) = &plan.strategy {
        (Some(rows(cp.chunk_size)?), Some(to_i64(cp.parallel)))
    } else if let ExtractionStrategy::Keyset(kp) = &plan.strategy {
        (Some(rows(kp.chunk_size)?), Some(to_i64(kp.parallel.max(1))))
    } else {
        (None, None)
    };
    Ok(crate::state::MetricRow {
        export_name: summary.export_name.clone(),
        run_id: summary.run_id.clone(),
        duration_ms: summary.duration_ms,
        total_rows: summary.total_rows,
        peak_rss_mb: Some(summary.peak_rss_mb),
        status: summary.status.clone(),
        error_message: summary.error_message.clone(),
        tuning_profile: None,
        format: Some(summary.format.clone()),
        mode: Some(summary.mode.clone()),
        files_produced: to_i64(summary.files_produced),
        bytes_written: to_i64(summary.bytes_written),
        bytes_read: to_i64(summary.bytes_read),
        retries: i64::from(summary.retries),
        validated: summary.validated,
        schema_changed: summary.schema_changed,
        files_committed: to_i64(summary.files_committed),
        reconciled: summary.reconciled,
        source_count: summary.source_count,
        quality_passed: summary.quality_passed,
        pg_temp_bytes_delta: summary.pg_temp_bytes_delta,
        batch_size: to_i64(summary.batch_size),
        batch_size_memory_mb: summary.batch_size_memory_mb.map(to_i64),
        skip_reason: summary.skip_reason.clone(),
        schema_fingerprint: summary.schema_fingerprint.clone(),
        chunk_size,
        parallel,
        source_type: Some(plan.source.source_type.ledger_label()),
        destination_type: Some(plan.destination.destination_type.label().to_string()),
        rivet_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        longest_chunk_ms: summary.journal.longest_chunk_ms(),
        chunk_key: plan.strategy.chunk_key().map(str::to_string),
        error_class: summary.error_class().map(str::to_string),
        cursor_min: summary.cursor_low.clone(),
        cursor_max: summary.cursor_high.clone(),
        key_descriptor_json: key_descriptor_json(plan, summary.key_native_type.as_deref()),
        offending_value: summary.offending_value.clone(),
        server_context_json: summary.server_context_json.clone(),
    })
}

/// The largest of the sampled, final and starting resident sizes, as the `i64` a run summary keeps.
pub(crate) fn peak_rss_mb(sampled: usize, after: usize, before: usize) -> i64 {
    i64::try_from(sampled.max(after).max(before)).unwrap_or(i64::MAX)
}

/// One counted WARN per column whose zero or partial dates were written as NULL.
fn warn_nulled_cells(engine: SourceType, cells: &[(String, u64)]) {
    for (column, n) in cells {
        if seeded!("mysql-zero-date-null-without-warn", false, true) {
            log::warn!(target: "rivet_pipeline::pipeline::job", "{}", zero_date_warning(engine, column, *n));
        }
    }
}

/// The clock and the memory sampler around one run.
pub(super) struct RunMeter {
    start: std::time::Instant,
    rss_before: usize,
    pub(super) sampler: crate::resource::RssPeakSampler,
}

impl RunMeter {
    /// Start measuring.
    pub(super) fn running() -> Self {
        let start = std::time::Instant::now();
        let rss_before = crate::resource::get_rss_mb();
        Self {
            start,
            rss_before,
            sampler: crate::resource::RssPeakSampler::start(rss_before, 100),
        }
    }

    /// Write what the run read, how long it took and its peak memory onto `summary`.
    pub(super) fn record_on(self, plan: &ResolvedRunPlan, summary: &mut RunSummary) {
        let rss_peak = self.sampler.stop();
        let rss_after = crate::resource::get_rss_mb();
        summary.bytes_read = plan.bytes_read.load(std::sync::atomic::Ordering::Relaxed);
        summary.nulled_cells = plan.nulled_cells.snapshot();
        warn_nulled_cells(plan.source.source_type, &summary.nulled_cells);
        summary.duration_ms = i64::try_from(self.start.elapsed().as_millis()).unwrap_or(i64::MAX);
        summary.peak_rss_mb = peak_rss_mb(rss_peak, rss_after, self.rss_before);
    }
}

/// `settled`, or for a run nothing else stopped, why the state did not take the row of its end.
pub(crate) fn settled_and_recorded(
    settled: Result<()>,
    recorded: Result<()>,
    summary: &RunSummary,
    kind: &str,
) -> Result<()> {
    let Err(e) = recorded else {
        return settled;
    };
    let export = &summary.export_name;
    if seeded!("unrecorded-end-exits-zero", true, settled.is_err()) {
        log::warn!(target: "rivet_pipeline::pipeline::job",
            "{kind} '{export}': metrics write failed (run outcome not stored): {e:#}"
        );
        return settled;
    }
    Err(e.context(format!(
        "{kind} '{export}': the run delivered its rows ({}), and the state database did not \
         store its end",
        summary.total_rows
    )))
}

/// Warn that the run's event journal was not stored.
pub(super) fn warn_unstored_journal(stored: Result<()>, summary: &RunSummary, kind: &str) {
    if let Err(e) = stored {
        log::warn!(target: "rivet_pipeline::pipeline::job",
            "{} '{}': journal persist failed (run history not stored): {:#}",
            kind,
            summary.export_name,
            e
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::config::SourceType;
    use crate::pipeline::job;
    use crate::pipeline::job::metrics::{
        OwedRow, build_metric_row, record_metrics, recorded, warn_nulled_cells,
    };
    use crate::pipeline::job::test_support::chunked_plan_with_quality;
    use crate::pipeline::summary::RunSummary;
    use crate::plan::{ChunkedPlan, ExtractionStrategy};
    use crate::state::StateStore;

    /// Work recorded as a run leaves one closed row, whether it passed, failed, skipped or only its `_SUCCESS` is missing, and its own result.
    #[test]
    fn recorded_work_closes_its_row_however_it_ends() {
        use crate::error::{coded, codes};
        let unmarked = codes::DEST_SUCCESS_MARKER_NOT_WRITTEN;
        for (fails, skips, status) in [
            (None, false, "success"),
            (None, true, "skipped"),
            (Some(unmarked), false, "success"),
            (Some(codes::DEST_MANIFEST_NOT_WRITTEN), false, "failed"),
        ] {
            let plan = chunked_plan_with_quality(None);
            let state = StateStore::open_in_memory().unwrap();
            let done = recorded(&state, &plan, "repair", |summary| {
                let (run, export) = (&summary.run_id, &summary.export_name);
                let metrics = state.metrics();
                metrics.project_running_aggregate(run, export, &summary.mode, "parquet")?;
                if skips {
                    summary.status = "skipped".into();
                }
                fails.map_or(Ok(()), |code| Err(coded(code, "why")))
            });
            assert_eq!(done.is_err(), fails.is_some());
            let rows = state.metrics().get_metrics(None, 9).unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(
                (rows[0].status.as_str(), rows[0].mode.as_deref()),
                (status, Some("repair"))
            );
            assert_eq!(rows[0].error_message.is_some(), fails.is_some());
        }
    }

    /// The summary keeps the largest of the three sizes, and a size past `i64::MAX` saturates instead of wrapping negative.
    #[test]
    fn peak_rss_is_the_largest_size_and_saturates() {
        assert_eq!(job::metrics::peak_rss_mb(10, 20, 5), 20);
        assert_eq!(job::metrics::peak_rss_mb(30, 20, 5), 30);
        assert_eq!(job::metrics::peak_rss_mb(10, 20, 50), 50);
        assert_eq!(job::metrics::peak_rss_mb(0, 0, 0), 0);
        assert_eq!(job::metrics::peak_rss_mb(usize::MAX, 1, 1), i64::MAX);
    }

    #[test]
    fn a_finished_run_is_stored_in_the_metrics() {
        let state = StateStore::open_in_memory().unwrap();
        let summary = RunSummary::stub_for_testing("run-rm", "orders");
        record_metrics(
            OwedRow::for_test(),
            &state,
            &summary,
            &chunked_plan_with_quality(None),
        )
        .unwrap();
        let stored = state.metrics().get_metrics(None, 10).unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].export_name, "orders");
    }

    #[test]
    fn build_metric_row_maps_every_summary_and_plan_field() {
        let mut summary = RunSummary::stub_for_testing("run-bmr", "orders");
        summary.duration_ms = 1234;
        summary.total_rows = 50_000;
        summary.peak_rss_mb = 142;
        summary.status = "success".into();
        summary.error_message = Some("export 'x': keyset could not read the 'id' value".into());
        summary.failure = Some(crate::error::FailureGroup::KeysetUnreadableKey);
        summary.cursor_low = Some("1".into());
        summary.cursor_high = Some("18446744073709551615".into());
        summary.offending_value = Some("9223372036854775800".into());
        summary.server_context_json =
            Some(r#"{"engine":"mysql","max_execution_time_ms":"30000"}"#.into());
        summary.key_native_type = Some("bigint unsigned".into());
        summary.format = "parquet".into();
        summary.mode = "chunked".into();
        summary.files_produced = 7;
        summary.bytes_written = 4096;
        summary.bytes_read = 65536;
        summary.retries = 2;
        summary.validated = Some(true);
        summary.schema_changed = Some(false);
        summary.files_committed = 6;
        summary.reconciled = Some(true);
        summary.source_count = Some(49_999);
        summary.quality_passed = Some(true);
        summary.pg_temp_bytes_delta = Some(1_048_576);
        summary.batch_size = 32_000;
        summary.batch_size_memory_mb = Some(256);
        summary.skip_reason = Some("manual".into());
        summary.schema_fingerprint = Some("fp-abc".into());

        summary.journal.push_test_chunk_span(0, 640);

        let mut plan = chunked_plan_with_quality(None);
        plan.strategy = ExtractionStrategy::Chunked(ChunkedPlan {
            column: "id".into(),
            chunk_size: 100_000,
            chunk_count: None,
            parallel: 4,
            by_days: None,
            checkpoint: false,
            max_attempts: 3,
        });

        let crate::state::MetricRow {
            export_name,
            run_id,
            duration_ms,
            total_rows,
            peak_rss_mb,
            status,
            error_message,
            tuning_profile,
            format,
            mode,
            files_produced,
            bytes_written,
            bytes_read,
            retries,
            validated,
            schema_changed,
            files_committed,
            reconciled,
            source_count,
            quality_passed,
            pg_temp_bytes_delta,
            batch_size,
            batch_size_memory_mb,
            skip_reason,
            schema_fingerprint,
            chunk_size,
            parallel,
            source_type,
            destination_type,
            rivet_version,
            longest_chunk_ms,
            chunk_key,
            error_class,
            cursor_min,
            cursor_max,
            key_descriptor_json,
            offending_value,
            server_context_json,
        } = build_metric_row(&summary, &plan).unwrap();

        assert_eq!(export_name, "orders");
        assert_eq!(run_id, "run-bmr");
        assert_eq!(duration_ms, 1234);
        assert_eq!(total_rows, 50_000);
        assert_eq!(peak_rss_mb, Some(142));
        assert_eq!(status, "success");
        assert_eq!(
            error_message.as_deref(),
            Some("export 'x': keyset could not read the 'id' value")
        );
        assert_eq!(tuning_profile, None);
        assert_eq!(format.as_deref(), Some("parquet"));
        assert_eq!(mode.as_deref(), Some("chunked"));
        assert_eq!(files_produced, 7);
        assert_eq!(bytes_written, 4096);
        assert_eq!(bytes_read, 65536);
        assert_eq!(retries, 2);
        assert_eq!(validated, Some(true));
        assert_eq!(schema_changed, Some(false));
        assert_eq!(files_committed, 6);
        assert_eq!(reconciled, Some(true));
        assert_eq!(source_count, Some(49_999));
        assert_eq!(quality_passed, Some(true));
        assert_eq!(pg_temp_bytes_delta, Some(1_048_576));
        assert_eq!(batch_size, 32_000);
        assert_eq!(batch_size_memory_mb, Some(256));
        assert_eq!(skip_reason.as_deref(), Some("manual"));
        assert_eq!(schema_fingerprint.as_deref(), Some("fp-abc"));
        assert_eq!(chunk_size, Some(100_000));
        assert_eq!(parallel, Some(4));
        assert_eq!(source_type.as_deref(), Some("postgres"));
        assert_eq!(destination_type.as_deref(), Some("local"));
        assert_eq!(rivet_version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
        assert_eq!(longest_chunk_ms, Some(640));
        assert_eq!(longest_chunk_ms, summary.journal.longest_chunk_ms());
        assert_eq!(chunk_key.as_deref(), Some("id"));
        assert_eq!(
            error_class.as_deref(),
            Some("keyset_unreadable_key"),
            "error_class is the label of the failure's cause"
        );
        assert_eq!(cursor_min.as_deref(), Some("1"));
        assert_eq!(cursor_max.as_deref(), Some("18446744073709551615"));
        let kd = key_descriptor_json.expect("chunked strategy carries a key descriptor");
        assert!(kd.contains("\"strategy\":\"chunked\""), "{kd}");
        assert!(kd.contains("\"key\":\"id\""), "{kd}");
        assert!(kd.contains("\"db_type\":\"bigint unsigned\""), "{kd}");
        assert!(kd.contains("\"unsigned\":true"), "{kd}");
        assert_eq!(offending_value.as_deref(), Some("9223372036854775800"));
        assert!(
            server_context_json
                .as_deref()
                .is_some_and(|s| s.contains("max_execution_time_ms")),
            "server_context flows from the summary: {server_context_json:?}"
        );
    }

    #[test]
    fn build_metric_row_non_chunked_has_no_chunk_dims() {
        let mut plan = chunked_plan_with_quality(None);
        plan.strategy = ExtractionStrategy::Snapshot;
        let summary = RunSummary::stub_for_testing("run-snap", "orders");

        let row = build_metric_row(&summary, &plan).unwrap();

        assert!(row.chunk_size.is_none(), "snapshot has no chunk_size");
        assert!(row.parallel.is_none(), "snapshot has no parallel");
        assert_eq!(row.source_type.as_deref(), Some("postgres"));
        assert_eq!(row.destination_type.as_deref(), Some("local"));
    }

    /// A keyset run's metric row carries its page size and its fan-out.
    #[test]
    fn a_keyset_runs_metric_row_carries_its_page_size_and_its_fan_out() {
        let keyset = |parallel| {
            let mut plan = chunked_plan_with_quality(None);
            plan.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
                key_column: "order_no".into(),
                chunk_size: 250,
                checkpoint: false,
                incremental: false,
                parallel,
                key_rest: Vec::new(),
            });
            build_metric_row(&RunSummary::stub_for_testing("run-keyset", "orders"), &plan).unwrap()
        };
        let row = keyset(4);
        assert_eq!((row.chunk_size, row.parallel), (Some(250), Some(4)));
        assert_eq!(row.chunk_key.as_deref(), Some("order_no"));
        assert_eq!(keyset(0).parallel, Some(1), "one reader is one worker");
    }

    /// One WARN per nulled column, each naming the column and its count.
    #[test]
    fn a_run_that_nulled_cells_warns_once_per_column_with_its_count() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        warn_nulled_cells(
            SourceType::Mysql,
            &[("nulled_cells_a".into(), 3), ("nulled_cells_b".into(), 1)],
        );
        assert_eq!(
            captured_warnings_mentioning("nulled_cells_a"),
            ["column `nulled_cells_a`: 3 MySQL zero or partial date value(s) written as NULL"]
        );
        assert_eq!(
            captured_warnings_mentioning("nulled_cells_b"),
            ["column `nulled_cells_b`: 1 MySQL zero or partial date value(s) written as NULL"]
        );
    }
}
