//! The baseline legs of a CDC export: which ran, what they leave recorded, and the outcome they fold into.

use crate::config::ExportConfig;
use crate::error::Result;
use crate::pipeline::cdc_admission::Stream;
use crate::pipeline::job::status::synthetic_failed_summary;
use crate::pipeline::summary::{FailedAfterDelivery, RunSummary};
use crate::pipeline::{aggregate, cdc_job, cdc_release, manifest_writer};
use crate::state::StateStore;

/// Whether a CDC export's pending snapshot legs run on the pool.
pub(super) fn snapshot_legs_fan_out(allowed: bool, legs: usize) -> bool {
    allowed && legs > 1
}

/// A CDC export's outcome under its own name: a failed leg stops it (one that did not deliver before one that only lacks `_SUCCESS`), else the stream runs.
pub(super) fn cdc_outcome_with_legs(
    export_name: &str,
    legs: Vec<(Result<()>, RunSummary)>,
    stream: impl FnOnce() -> (Result<()>, RunSummary),
) -> (Result<()>, RunSummary) {
    let entries = legs
        .iter()
        .map(|(_, leg)| aggregate::entry_from_summary(leg))
        .collect();
    let failed_leg = legs
        .into_iter()
        .filter_map(|(res, leg)| res.err().map(|e| (e, leg.run_id, leg.told)))
        .min_by_key(|(e, ..)| manifest_writer::is_unmarked_stop(e));
    let (result, mut summary) = match failed_leg {
        Some((e, run_id, told)) => {
            if seeded!("failed-baseline-stream-runs-anyway", true, false) {
                crate::error::best_effort("the seeded stream", stream().0);
            }
            let mut failed = synthetic_failed_summary(export_name, &e);
            failed.mode = crate::pipeline::cdc_job::MODE_LABEL.into();
            failed.run_id = run_id;
            failed.told = told;
            failed.failed_after_delivery =
                manifest_writer::is_unmarked_stop(&e).then_some(FailedAfterDelivery::Marker);
            (Err(e), failed)
        }
        None => stream(),
    };
    summary.snapshot_legs = entries;
    (result, summary)
}

/// Record one finished baseline snapshot in the state DB, right after it lands, in place of the columns the stream last read; best-effort.
pub(super) fn record_snapshot_done(
    state: &StateStore,
    export: &ExportConfig,
    synth: &ExportConfig,
    summary: &RunSummary,
) {
    use crate::pipeline::cdc_added::{Records, forget_streamed_columns, keep_baseline_columns};
    summary.pending_baselines.clone().commit(state);
    if let Some(table) = synth.snapshot_label.as_deref().or(synth.table.as_deref())
        && let at = Records::of(export, table)
        && let Err(e) = keep_baseline_columns(state, &at, &summary.pending_baselines)
            .and_then(|()| forget_streamed_columns(state, &at))
            .and_then(|()| {
                state.baselines().mark_snapshot_done(
                    &export.name,
                    table,
                    &synth.destination.state_key(),
                    &summary.journal.run_id,
                )
            })
    {
        log::warn!(target: "rivet_pipeline::pipeline::job",
            "cdc: snapshot-completion persist failed for '{}' table '{}': {:#}",
            export.name,
            table,
            e
        );
    }
}

/// Whether a baseline leg's outcome leaves its table's snapshot done: it succeeded, or it delivered and failed only at its `_SUCCESS`.
pub(super) fn baseline_landed(result: &Result<()>) -> bool {
    seeded!(
        "unmarked-baseline-is-retaken",
        result.is_ok(),
        manifest_writer::landed(result)
    )
}

/// A stop before the baseline legs: releases a first run's anchor and records the failed run.
pub(super) fn stop_around_baseline(
    stream: Stream<'_>,
    state: &StateStore,
    first_run: Option<cdc_release::FirstRun>,
    e: anyhow::Error,
) -> (Result<()>, RunSummary) {
    let summary = cdc_job::refused_run(stream, state, &e);
    let stopped = Err(e);
    if let Some(first) = first_run {
        first.release_after(stream.config, state, &stopped);
    }
    summary.emit_finished();
    (stopped, summary)
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::pipeline::aggregate;
    use crate::pipeline::job::snapshot_legs::{
        cdc_outcome_with_legs, record_snapshot_done, snapshot_legs_fan_out,
    };
    use crate::pipeline::manifest_writer::Delivery;
    use crate::pipeline::summary::RunSummary;
    use crate::state::StateStore;

    fn cdc_export() -> crate::config::ExportConfig {
        let cfg = crate::config::Config::from_yaml(
            "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\n\
             exports:\n  - name: cdc\n    mode: cdc\n    tables: [orders, items]\n\
             \x20   format: parquet\n    cdc:\n      checkpoint: /tmp/ck\n\
             \x20   destination:\n      type: local\n      path: ./out\n",
        )
        .expect("a two-table CDC config loads");
        cfg.exports[0].clone()
    }

    /// Snapshot legs go to the pool only when this run allows it AND there is more than one.
    #[test]
    fn snapshot_legs_fan_out_needs_permission_and_more_than_one_leg() {
        assert!(snapshot_legs_fan_out(true, 2));
        assert!(
            !snapshot_legs_fan_out(true, 1),
            "one leg gains nothing from a pool"
        );
        assert!(
            !snapshot_legs_fan_out(false, 5),
            "not allowed, never pooled"
        );
    }

    /// One finished run of `name` that wrote `rows` rows in `files` parts.
    fn wrote(name: &str, status: &str, rows: i64, files: usize) -> (Result<()>, RunSummary) {
        let summary = RunSummary {
            run_id: format!("{name}_run"),
            export_name: name.into(),
            status: status.into(),
            total_rows: rows,
            files_produced: files,
            bytes_written: u64::try_from(rows).unwrap() * 10,
            bytes_read: u64::try_from(rows).unwrap() * 20,
            mode: "cdc".into(),
            ..Default::default()
        };
        let result = if status == "failed" {
            Err(test_anyhow!("{name} broke"))
        } else {
            Ok(())
        };
        (result, summary)
    }

    /// The CDC export's entry counts its legs and its stream.
    #[test]
    fn a_cdc_entry_counts_its_snapshot_legs_and_its_stream() {
        let legs = vec![
            wrote("pg_cdc__snapshot_a", "success", 1000, 1),
            wrote("pg_cdc__snapshot_b", "success", 5000, 1),
        ];
        let (result, summary) =
            cdc_outcome_with_legs("pg_cdc", legs, || wrote("pg_cdc", "success", 3, 1));
        assert!(result.is_ok());
        assert_eq!((summary.total_rows, summary.files_produced), (3, 1));
        let e = aggregate::entry_from_summary(&summary);
        assert_eq!(
            (
                e.export_name.as_str(),
                e.status.as_str(),
                e.rows,
                e.files,
                e.bytes,
                e.bytes_read
            ),
            ("pg_cdc", "success", 6003, 3, 60_030, 120_060)
        );
    }

    /// A failed leg fails the CDC export under its own name, with every leg's rows.
    #[test]
    fn a_failed_snapshot_leg_fails_the_cdc_entry_under_its_own_name() {
        let legs = vec![
            wrote("pg_cdc__snapshot_a", "success", 1000, 1),
            wrote("pg_cdc__snapshot_b", "failed", 40, 1),
        ];
        let (result, summary) = cdc_outcome_with_legs("pg_cdc", legs, || {
            panic!("the stream must not run after a failed leg")
        });
        assert_eq!(
            format!("{:#}", result.expect_err("the export fails")),
            "pg_cdc__snapshot_b broke"
        );
        let e = aggregate::entry_from_summary(&summary);
        assert_eq!(
            (
                e.export_name.as_str(),
                e.status.as_str(),
                e.mode.as_str(),
                e.rows,
                e.files
            ),
            ("pg_cdc", "failed", "cdc", 1040, 2)
        );
        assert_eq!(e.error_message.as_deref(), Some("pg_cdc__snapshot_b broke"));
        assert_eq!(
            e.run_id, "pg_cdc__snapshot_b_run",
            "the run id names the failed leg's own metric row"
        );
    }

    /// A leg that did not deliver names the export's stop before a leg that only lacks its `_SUCCESS`.
    #[test]
    fn an_undelivered_leg_outranks_an_unmarked_one() {
        let unmarked = Delivery::Delivered {
            marker: crate::pipeline::manifest_writer::Marker::Missing("no `_SUCCESS`".into()),
        };
        let first = (unmarked.stop(), wrote("a", "failed", 10, 1).1);
        let legs = vec![first, wrote("b", "failed", 0, 0)];
        let (result, summary) =
            cdc_outcome_with_legs("pg_cdc", legs, || panic!("the stream must not run"));
        assert_eq!(result.unwrap_err().to_string(), "b broke");
        assert_eq!(summary.failed_after_delivery, None);
    }

    /// Without legs the stream's outcome is the export's, unchanged.
    #[test]
    fn a_cdc_run_without_legs_is_its_stream() {
        let (result, summary) =
            cdc_outcome_with_legs("pg_cdc", Vec::new(), || wrote("pg_cdc", "success", 7, 2));
        assert!(result.is_ok());
        let e = aggregate::entry_from_summary(&summary);
        assert_eq!((e.rows, e.files, e.bytes, e.bytes_read), (7, 2, 70, 140));
    }

    /// A finished leg is recorded under the key the next run's snapshot plan asks for.
    #[test]
    fn a_finished_snapshot_leg_is_recorded_under_the_key_the_plan_reads() {
        let export = cdc_export();
        let leg =
            crate::pipeline::cdc_job::synth_snapshot_export_for_test(&export, "orders", "orders");
        let state = StateStore::open_in_memory().unwrap();
        let key = leg.destination.state_key();
        assert!(
            !state
                .baselines()
                .recorded("cdc", "orders", &key)
                .unwrap()
                .is_done(),
            "fixture starts undone"
        );
        let mut summary = RunSummary::default();
        summary.journal.run_id = "leg-run".into();
        record_snapshot_done(&state, &export, &leg, &summary);
        assert!(
            state
                .baselines()
                .recorded("cdc", "orders", &key)
                .unwrap()
                .is_done(),
            "the leg must be marked done where snapshot_plan looks"
        );
        assert!(
            !state
                .baselines()
                .recorded("cdc", "items", &key)
                .unwrap()
                .is_done(),
            "only the leg that finished"
        );
    }
}
