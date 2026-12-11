//! **Layer: Execution** (with bounded persistence writes)

use std::time::Duration;

use super::RunSummary;
use super::chunked::{run_chunked_sequential, run_chunked_sequential_checkpoint};
use super::retry::{RetryClass, classify_error};
use crate::error::{DataIntegrityError, Result};
use crate::journal::RunEvent;
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::source::{self, Source};
use crate::state::StateStore;

pub(crate) fn run_with_reconnect(
    state: &StateStore,
    progress: &crate::state::ProgressClaim<'_>,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    config_path: &str,
    chunk_source: super::chunked::ChunkSource,
) -> Result<()> {
    let mut last_err: Option<anyhow::Error> = None;
    let before_first_attempt = summary.clone();

    for attempt in 0..=plan.tuning.max_retries {
        summary.ledger = Default::default();
        if attempt > 0 {
            reset_for_retry(summary, &before_first_attempt);
            summary.retries = attempt;
            let class = last_err
                .as_ref()
                .map(classify_error)
                .unwrap_or(RetryClass::Permanent);
            if class.needs_reconnect() {
                summary.reconnects = summary.reconnects.saturating_add(1);
            }
            let backoff = super::retry::retry_backoff_ms(
                plan.tuning.retry_backoff_ms,
                attempt,
                class.extra_delay_ms(),
            );
            log::warn!(
                "export '{}': retry {}/{} in {}ms{}({})",
                plan.export_name,
                attempt,
                plan.tuning.max_retries,
                backoff,
                if class.needs_reconnect() {
                    " [reconnecting] "
                } else {
                    " "
                },
                last_err
                    .as_ref()
                    .map(crate::redact::redact_error)
                    .unwrap_or_default(),
            );
            summary.journal.record(RunEvent::RetryAttempted {
                attempt,
                reason: last_err
                    .as_ref()
                    .map(crate::redact::redact_error)
                    .unwrap_or_default(),
                backoff_ms: backoff,
            });
            std::thread::sleep(Duration::from_millis(backoff));
        }

        let mut src = match source::create_source(&plan.source) {
            Ok(mut s) => {
                if let (Some(collection), Some(incarnation)) = (
                    crate::sql::strip_select_star_from(&plan.base_query),
                    plan.collection_incarnation.as_deref(),
                ) {
                    s.pin_incarnation(collection, incarnation);
                }
                s
            }
            Err(e) => {
                if should_fail_fast_on_connect(attempt, &e) {
                    return Err(e.context(format!(
                        "cannot reach the source — run `rivet doctor -c {config_path}` to diagnose (is the host/port right and the server up?)"
                    )));
                }
                if super::retry::should_retry(super::retry::Attempt {
                    attempt,
                    max_retries: plan.tuning.max_retries,
                    error: &e,
                }) {
                    log::warn!(
                        "export '{}': connection failed, will retry: {}",
                        plan.export_name,
                        crate::redact::redact_error(&e)
                    );
                    last_err = Some(e);
                    continue;
                }
                return Err(attach_connect_hint(e, &plan.source));
            }
        };

        match run_export(
            &mut *src,
            state,
            progress,
            plan,
            summary,
            config_path,
            chunk_source.clone(),
        ) {
            Ok(()) => return Ok(()),
            Err(e) => match decide_export_retry(
                attempt,
                plan.tuning.max_retries,
                summary.files_committed_here(),
                &plan.export_name,
                &e,
            ) {
                ExportRetry::Retry => {
                    last_err = Some(e);
                    continue;
                }
                ExportRetry::BailDuplicateGuard(err) => return Err(err),
                ExportRetry::BailOriginal => return Err(e),
            },
        }
    }

    Err(last_err.unwrap_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            "export failed after retries",
        )
    }))
}

/// Roll `summary` back to its state before the first attempt, keeping what spans attempts (the journal and the reconnect count).
fn reset_for_retry(summary: &mut RunSummary, before_first_attempt: &RunSummary) {
    let journal = std::mem::take(&mut summary.journal);
    let reconnects = summary.reconnects;
    *summary = before_first_attempt.clone();
    summary.journal = journal;
    summary.reconnects = reconnects;
}

/// Outcome of the retry decision in `run_with_reconnect`.
#[derive(Debug)]
enum ExportRetry {
    /// Caller should consume the error, sleep the backoff, and retry.
    Retry,
    /// Caller must propagate this synthesised error.
    BailDuplicateGuard(anyhow::Error),
    /// Caller must propagate the *original* error (either permanent, or we have exhausted the retry budget).
    BailOriginal,
}

/// Should a CONNECT failure end the run immediately, before any backoff?
fn should_fail_fast_on_connect(attempt: u32, e: &anyhow::Error) -> bool {
    attempt == 0 && is_port_closed(e)
}

fn decide_export_retry(
    attempt: u32,
    max_retries: u32,
    files_committed: usize,
    export_name: &str,
    err: &anyhow::Error,
) -> ExportRetry {
    if attempt >= max_retries || !classify_error(err).is_transient() {
        return ExportRetry::BailOriginal;
    }
    if files_committed > 0 {
        return ExportRetry::BailDuplicateGuard(
            DataIntegrityError::new(format!(
                "export '{}': transient error after {} file(s) written to destination \
                 — cannot safely retry (would duplicate rows). \
                 Run `rivet reconcile` to verify state. Original error: {:#}",
                export_name, files_committed, err
            ))
            .into(),
        );
    }
    ExportRetry::Retry
}

pub(crate) fn run_export(
    src: &mut dyn Source,
    state: &StateStore,
    progress: &crate::state::ProgressClaim<'_>,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    config_path: &str,
    chunk_source: super::chunked::ChunkSource,
) -> Result<()> {
    summary.state_backed = true;

    if let ExtractionStrategy::Keyset(kp) = &plan.strategy {
        if plan.source.source_type == crate::config::SourceType::Mongo && kp.parallel.max(1) > 1 {
            return super::mongo_parallel::run_mongo_parallel(plan, summary, state, kp);
        }
        return super::keyset::run_keyset(src, plan, summary, Some(state), progress);
    }

    if matches!(plan.strategy, ExtractionStrategy::Chunked(_)) {
        if plan.strategy.is_resumable() {
            return run_chunked_sequential_checkpoint(
                src,
                state,
                plan,
                summary,
                config_path,
                chunk_source,
                progress,
            );
        } else {
            return run_chunked_sequential(src, plan, summary, Some(state), chunk_source);
        }
    }

    let cursor_state = if plan.strategy.needs_cursor_state() {
        Some(progress.cursor()?)
    } else {
        None
    };
    let query = single_query(plan)?;

    run_single_export(
        src,
        &query,
        cursor_state.as_ref(),
        plan,
        Some(state),
        summary,
    )
}

/// Refuse a stored cursor past the `cursor_high` of the destination's last success manifest.
pub(super) fn refuse_a_cursor_past_the_manifest(
    plan: &ResolvedRunPlan,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<()> {
    if !progress.key().continues_high_water || progress.resume_run_id()?.is_some() {
        return Ok(());
    }
    let Some(stored) = progress.cursor()?.last_cursor_value else {
        return Ok(());
    };
    let export = &plan.export_name;
    let Some(high) = super::finalize::last_success_cursor_high(&plan.destination, export) else {
        return Ok(());
    };
    if cursor_is_past(&stored, &high) != Some(true) {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::STATE_CURSOR_PAST_MANIFEST,
        "export '{export}': its stored cursor `{stored}` is past `{high}`, the last value the \
         success manifest at `{}` says was delivered — continuing from it would never deliver \
         the rows between; nothing was read or written.\n  \
         Hint: `rivet state reset -c <config> --export {export}` starts the cursor over with a \
         full pass.",
        crate::manifest::destination_uri_for_manifest(&plan.destination)
    )
}

/// Whether `stored` orders after `high`: as numbers when both are, else as text of one length.
pub(crate) fn cursor_is_past(stored: &str, high: &str) -> Option<bool> {
    if let (Ok(a), Ok(b)) = (stored.parse::<i128>(), high.parse::<i128>()) {
        return Some(a > b);
    }
    if let (Ok(a), Ok(b)) = (stored.parse::<f64>(), high.parse::<f64>()) {
        return a.partial_cmp(&b).map(|o| o.is_gt());
    }
    (stored.len() == high.len()).then(|| stored > high)
}

pub(super) fn run_single_export(
    src: &mut dyn Source,
    query: &str,
    cursor: Option<&crate::types::CursorState>,
    plan: &ResolvedRunPlan,
    state: Option<&StateStore>,
    summary: &mut RunSummary,
) -> Result<()> {
    let request = source::ExportRequest::wrapped(
        query,
        &plan.base_query,
        &plan.tuning,
        &plan.column_overrides,
    )
    .with_catalog_hint_query(seeded!(
        "partition-child-loses-catalog-hints",
        None,
        plan.catalog_query.as_deref()
    ))
    .with_incremental(plan.strategy.incremental_plan())
    .with_cursor(seeded!(
        "incremental-read-ignores-the-stored-cursor",
        None,
        cursor
    ));

    let Some(sealed) = super::unit_driver::drive_unit(src, plan, summary, state, &request)? else {
        return Ok(());
    };

    if let (Some(last_val), Some(st)) = (&sealed.last_cursor_value, state) {
        let prior_low = st
            .get(&plan.export_name, &plan.source.state_key())
            .ok()
            .and_then(|e| e.last_cursor_value.clone());
        summary.cursor_column = plan
            .strategy
            .incremental_plan()
            .map(|p| p.column_for_storage_extract().to_string());
        summary.cursor_low = prior_low;
        summary.cursor_high = Some(last_val.clone());
    }

    log::info!("export '{}': data phase complete", plan.export_name);
    Ok(())
}

/// Round-2 audit #12: advance the incremental cursor AFTER the destination manifest is durable.
pub(super) fn commit_incremental_cursor(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &RunSummary,
) -> Result<()> {
    if let Some(cursor) = summary
        .cursor_high
        .clone()
        .filter(|_| seeded!("incremental-cursor-never-committed", false, true))
    {
        super::run_store::RunStore::finalize(state, plan, summary)
            .with_cursor(cursor.clone())
            .with_progression(super::run_store::Progression::Incremental { last_value: cursor })
            .commit()?;
    }
    Ok(())
}

/// True for connect errors that will NEVER recover on their own.
pub(crate) fn attach_connect_hint(
    e: anyhow::Error,
    source: &crate::config::SourceConfig,
) -> anyhow::Error {
    let category = crate::preflight::categorize_source_error(&e);
    match crate::preflight::source_error_hint(category, &e, &source.source_type) {
        Some(hint) => e.context(format!("{category} — {hint}")),
        None => e,
    }
}

fn is_port_closed(e: &anyhow::Error) -> bool {
    let m = format!("{e:#}").to_ascii_lowercase();
    m.contains("connection refused")
        || m.contains("no route to host")
        || m.contains("network unreachable")
        || matches!(
            crate::error::unreachable_marker_kind(e),
            Some(crate::error::UnreachableKind::Unresolvable)
        )
}

/// The one query a non-chunked plan runs, or the coded refusal for a strategy that resolves none on this source.
fn single_query(plan: &ResolvedRunPlan) -> Result<String> {
    plan.strategy
        .resolve_query(&plan.base_query, plan.source.source_type)
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_RUN_INVARIANT,
                format!(
                    "export '{}': its extraction strategy resolves no single query for this source",
                    plan.export_name
                ),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::test_support::test_plan;

    /// A strategy that resolves no single query on its source is refused with its code, not a panic.
    #[test]
    fn a_plan_whose_strategy_resolves_no_single_query_is_refused_with_its_code() {
        let mut plan = test_plan();
        plan.source.source_type = crate::config::SourceType::Mongo;
        plan.strategy = ExtractionStrategy::TimeWindow {
            column: "ts".into(),
            column_type: crate::config::TimeColumnType::Timestamp,
            days_window: 7,
        };
        let err = single_query(&plan).expect_err("a time window has no dialect on mongo");
        crate::error::assert_coded(&err, "RIVET_INTERNAL_RUN_INVARIANT", 6);
        plan.strategy = ExtractionStrategy::Snapshot;
        assert_eq!(single_query(&plan).as_deref().ok(), Some("SELECT 1"));
    }
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    use crate::config::SourceConfig;

    /// Source that emits no schema and no batches → sink sees 0 rows.
    struct EmptySource;

    impl crate::source::Source for EmptySource {
        fn export(
            &mut self,
            _request: &crate::source::ExportRequest<'_>,
            _sink: &mut dyn crate::source::BatchSink,
        ) -> crate::error::Result<()> {
            Ok(())
        }
        fn query_scalar(&mut self, _sql: &str) -> crate::error::Result<Option<String>> {
            Ok(None)
        }
        fn type_mappings(
            &mut self,
            _query: &str,
            _overrides: &crate::types::ColumnOverrides,
        ) -> crate::error::Result<Vec<crate::types::TypeMapping>> {
            Ok(vec![])
        }
    }

    /// Source that emits `n` rows with a single `id: Int64` column.
    struct RowSource(usize);

    impl crate::source::Source for RowSource {
        fn export(
            &mut self,
            _request: &crate::source::ExportRequest<'_>,
            sink: &mut dyn crate::source::BatchSink,
        ) -> crate::error::Result<()> {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            sink.on_schema(Arc::clone(&schema))?;
            if self.0 > 0 {
                #[expect(clippy::as_conversions)]
                let ids: Vec<i64> = (0..self.0 as i64).collect();
                let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids))])
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
                sink.on_batch(&batch)?;
            }
            Ok(())
        }
        fn query_scalar(&mut self, _sql: &str) -> crate::error::Result<Option<String>> {
            Ok(None)
        }
        fn type_mappings(
            &mut self,
            _query: &str,
            _overrides: &crate::types::ColumnOverrides,
        ) -> crate::error::Result<Vec<crate::types::TypeMapping>> {
            Ok(vec![])
        }
    }

    fn minimal_plan() -> ResolvedRunPlan {
        ResolvedRunPlan {
            export_name: "test_export".into(),
            source: SourceConfig {
                url: Some("postgresql://localhost/test".into()),
                ..test_plan().source
            },
            ..test_plan()
        }
    }

    fn run(
        src: &mut dyn crate::source::Source,
        plan: &ResolvedRunPlan,
    ) -> (crate::error::Result<()>, RunSummary) {
        let mut summary = RunSummary::new(plan);
        let result = run_single_export(src, "SELECT 1", None, plan, None, &mut summary);
        (result, summary)
    }

    /// 0 rows: the runner succeeds and leaves the status to the dispatcher.
    #[test]
    fn a_retry_starts_from_the_pre_attempt_summary_but_keeps_journal_and_reconnects() {
        let base = RunSummary {
            export_name: "e".into(),
            ..Default::default()
        };
        let mut s = base.clone();
        s.total_rows = 1000;
        s.files_committed = 3;
        s.files_adopted = 3;
        s.manifest_parts.push(crate::manifest::ManifestPart {
            part_id: 0,
            path: "p".into(),
            rows: 1000,
            size_bytes: 1,
            content_fingerprint: String::new(),
            content_md5: String::new(),
            status: crate::manifest::PartStatus::Committed,
        });
        s.reconnects = 2;
        s.journal.record(RunEvent::RetryAttempted {
            attempt: 1,
            reason: "x".into(),
            backoff_ms: 0,
        });
        let events = s.journal.entries.len();
        super::reset_for_retry(&mut s, &base);
        assert_eq!(
            (s.total_rows, s.files_committed, s.files_adopted),
            (0, 0, 0)
        );
        assert!(s.manifest_parts.is_empty());
        assert_eq!(s.reconnects, 2);
        assert_eq!(s.journal.entries.len(), events);
    }

    #[test]
    fn adopted_parts_are_not_parts_this_run_committed() {
        let mut s = RunSummary {
            files_committed: 3,
            files_adopted: 3,
            ..Default::default()
        };
        assert_eq!(s.files_committed_here(), 0);
        s.files_committed = 5;
        assert_eq!(s.files_committed_here(), 2);
    }

    #[test]
    fn zero_rows_no_skip_empty_succeeds() {
        let plan = minimal_plan();
        let (result, summary) = run(&mut EmptySource, &plan);
        result.expect("0 rows without skip_empty should succeed");
        assert_eq!(summary.total_rows, 0);
        assert_ne!(summary.status, "skipped");
    }

    /// single grades nothing itself: it writes its part and hands what its sink measured to the ledger, whose seam grades every runner.
    #[test]
    fn single_feeds_its_quality_measurements_to_the_ledger_and_grades_nothing() {
        let out = tempfile::tempdir().unwrap();
        let mut plan = minimal_plan();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        plan.quality = Some(crate::config::QualityConfig {
            row_count_min: Some(100),
            row_count_max: None,
            null_ratio_max: Default::default(),
            unique_columns: vec!["id".into()],
            unique_max_entries: None,
        });
        let (result, summary) = run(&mut RowSource(3), &plan);
        result.expect("the runner no longer applies the gate");
        assert_eq!(summary.quality_passed, None);
        assert_eq!(summary.files_committed, 1, "a 3-row run commits its part");
        assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 1);
        let q = &summary.ledger.observed.quality;
        assert!(
            q.columns.is_some(),
            "the rules travel with the measurements"
        );
        assert_eq!(q.unique_non_null_counts.get("id"), Some(&3));
        assert_eq!(q.unique_sets.get("id").map(|s| s.len()), Some(3));
    }

    /// The phases a unit passes, in order: the source read, then the part's file, then its manifest row.
    #[test]
    fn a_unit_reaches_its_phases_in_the_order_the_driver_owns() {
        use super::super::unit_driver::{UnitPhase, reached};
        let out = tempfile::tempdir().unwrap();
        let mut plan = minimal_plan();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        let _ = reached::take();
        let (result, _) = run(&mut RowSource(3), &plan);
        result.unwrap();
        assert_eq!(
            reached::take(),
            [
                UnitPhase::SourceRead,
                UnitPhase::FileWrite,
                UnitPhase::ManifestUpdate
            ]
        );
        let (result, _) = run(&mut EmptySource, &plan);
        result.unwrap();
        assert_eq!(
            reached::take(),
            [UnitPhase::SourceRead],
            "a unit with no row has no file to crash after"
        );
    }

    fn transient_err() -> anyhow::Error {
        anyhow::anyhow!("connection reset by peer")
    }

    fn permanent_err() -> anyhow::Error {
        anyhow::anyhow!("permission denied for table users")
    }

    /// The CONNECT decisions, which `is_port_closed`'s own test does not reach.
    #[test]
    fn a_dead_endpoint_bails_on_the_first_attempt_and_a_blip_still_retries() {
        let dead = anyhow::anyhow!("connection refused");

        assert!(
            should_fail_fast_on_connect(0, &dead),
            "nothing is listening — the ~14s of escalating backoff buys the same error"
        );
        assert!(
            !should_fail_fast_on_connect(0, &transient_err()),
            "a RESET mid-handshake recovers; failing fast on it turns a blip into a failed run"
        );
        assert!(
            !should_fail_fast_on_connect(1, &dead),
            "past the first attempt the backoff is already spent — the fast path is pointless"
        );
    }

    #[test]
    fn decide_retry_transient_with_budget_and_no_files_retries() {
        let d = decide_export_retry(0, 3, 0, "orders", &transient_err());
        assert!(matches!(d, ExportRetry::Retry), "got: {d:?}");
    }

    #[test]
    fn decide_retry_transient_after_files_committed_is_duplicate_guard() {
        let err = transient_err();
        let d = decide_export_retry(1, 3, 2, "orders", &err);
        #[expect(clippy::wildcard_enum_match_arm)]
        match d {
            ExportRetry::BailDuplicateGuard(synth) => {
                let s = format!("{:#}", synth);
                assert!(
                    s.contains("2 file(s) written"),
                    "must surface how many files were committed: {s}"
                );
                assert!(
                    s.contains("would duplicate rows"),
                    "must explain the invariant being protected: {s}"
                );
                assert!(s.contains("rivet reconcile"), "must hint at recovery: {s}");
                assert!(
                    s.contains("connection reset"),
                    "must chain the original error: {s}"
                );
            }
            other => panic!("expected BailDuplicateGuard, got {other:?}"),
        }
    }

    #[test]
    fn duplicate_guard_is_typed_data_integrity_exit_3() {
        let err = transient_err();
        let d = decide_export_retry(1, 3, 2, "orders", &err);
        #[expect(clippy::wildcard_enum_match_arm)]
        let synth = match d {
            ExportRetry::BailDuplicateGuard(e) => e,
            other => panic!("expected BailDuplicateGuard, got {other:?}"),
        };
        assert!(
            synth.downcast_ref::<DataIntegrityError>().is_some(),
            "duplicate-guard bail must carry the DataIntegrityError marker"
        );
        assert_eq!(crate::error::classify_exit(&synth), 3);
    }

    #[test]
    fn decide_retry_a_quality_stop_named_like_a_timeout_bails_original() {
        let err: anyhow::Error = DataIntegrityError::new(crate::quality::failure_message(
            "session_timeouts",
            &["column 'timeout_ms': 3 duplicate values"],
        ))
        .into();
        let d = decide_export_retry(0, 3, 0, "session_timeouts", &err);
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    #[test]
    fn decide_retry_transient_after_budget_exhausted_bails_original() {
        let d = decide_export_retry(3, 3, 0, "orders", &transient_err());
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    #[test]
    fn decide_retry_permanent_error_bails_immediately_regardless_of_budget() {
        let d = decide_export_retry(0, 3, 0, "orders", &permanent_err());
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    #[test]
    fn decide_retry_permanent_error_after_files_does_not_synthesise_duplicate_guard() {
        let d = decide_export_retry(0, 3, 5, "orders", &permanent_err());
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    #[test]
    fn decide_retry_zero_max_retries_never_retries() {
        let d = decide_export_retry(0, 0, 0, "orders", &transient_err());
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    #[test]
    fn is_port_closed_fast_bails_dead_endpoints_not_transient_blips() {
        assert!(is_port_closed(&anyhow::anyhow!(
            "error connecting to server: Connection refused (os error 61)"
        )));
        assert!(is_port_closed(&anyhow::anyhow!(
            "No route to host (os error 65)"
        )));
        let unresolved = crate::unreachable::describe_unreachable(
            "postgresql://rivet-no-such-host.invalid:5432/db",
            crate::unreachable::Surface::Source,
            anyhow::anyhow!(
                "dns error: failed to lookup address information: Name or service not known"
            ),
        );
        assert!(is_port_closed(&unresolved), "{unresolved:#}");
        assert!(
            !is_port_closed(&anyhow::anyhow!(
                "dns error: failed to lookup address information: Name or service not known"
            )),
            "the seam's marker, not the words of an error, says the host did not resolve"
        );
        assert!(!is_port_closed(&anyhow::anyhow!(
            "connection reset by peer (os error 54)"
        )));
        assert!(!is_port_closed(&anyhow::anyhow!("broken pipe")));
        assert!(!is_port_closed(&anyhow::anyhow!(
            "db error: FATAL: the database system is starting up"
        )));
    }

    #[test]
    fn a_stored_cursor_is_past_the_manifest_only_when_it_orders_after_cursor_high() {
        assert_eq!(cursor_is_past("9", "10"), Some(false));
        assert_eq!(cursor_is_past("40", "40"), Some(false));
        assert_eq!(cursor_is_past("040", "40"), Some(false));
        assert_eq!(cursor_is_past("12.50", "12.5"), Some(false));
        assert_eq!(cursor_is_past("42", "40"), Some(true));
        assert_eq!(cursor_is_past("18446744073709551615", "40"), Some(true));
        assert_eq!(cursor_is_past("12.5", "12.75"), Some(false));
        assert_eq!(
            cursor_is_past("2026-02-01T00:00:00Z", "2026-01-31T23:59:59Z"),
            Some(true)
        );
        assert_eq!(
            cursor_is_past("2026-01-01T00:00:00Z", "2026-01-31T23:59:59Z"),
            Some(false)
        );
        assert_eq!(
            cursor_is_past("2026-01-31T23:59:59Z", "2026-01-31T23:59:59Z"),
            Some(false)
        );
        assert_eq!(
            cursor_is_past("2026-02-01 00:00:00.5", "2026-02-01 00:00:00"),
            None
        );
        assert_eq!(cursor_is_past("abc", "ab"), None);
    }

    #[test]
    fn no_success_manifest_means_no_cursor_high_to_compare_with() {
        use super::super::finalize::last_success_cursor_high;
        let dir = tempfile::tempdir().unwrap();
        let dest = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        assert_eq!(
            last_success_cursor_high(&dest, "orders"),
            None,
            "no manifest"
        );
        let write = |status: &str, export: &str, high: Option<&str>| {
            let high = high.map_or(String::new(), |h| {
                format!(
                    ", \"extraction\": {{\"strategy\": \"incremental\", \"cursor_high\": \"{h}\"}}"
                )
            });
            std::fs::write(
                dir.path().join("manifest.json"),
                format!(
                    "{{\"manifest_version\": 1, \"run_id\": \"r\", \"export_name\": \"{export}\", \
                     \"export_family\": \"{export}\", \"mode\": \"incremental\", \"started_at\": \"\", \
                     \"finished_at\": \"\", \"status\": \"{status}\", \
                     \"source\": {{\"engine\": \"postgres\"{high}}}, \
                     \"destination\": {{\"kind\": \"local\", \"uri\": \"x\"}}, \"format\": \"parquet\", \
                     \"compression\": \"zstd\", \"schema_fingerprint\": \"\", \"row_count\": 0, \
                     \"part_count\": 0, \"parts\": []}}"
                ),
            )
            .unwrap();
        };
        write("success", "orders", Some("40"));
        assert_eq!(
            last_success_cursor_high(&dest, "orders").as_deref(),
            Some("40")
        );
        write("failed", "orders", Some("40"));
        assert_eq!(
            last_success_cursor_high(&dest, "orders"),
            None,
            "not a success"
        );
        write("success", "other", Some("40"));
        assert_eq!(
            last_success_cursor_high(&dest, "orders"),
            None,
            "another export's"
        );
        write("success", "orders", None);
        assert_eq!(
            last_success_cursor_high(&dest, "orders"),
            None,
            "no cursor recorded"
        );
    }

    #[test]
    fn a_stored_cursor_past_the_success_manifest_is_refused_by_code() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::plan::test_support::test_plan();
        plan.strategy =
            crate::plan::ExtractionStrategy::Incremental(crate::plan::IncrementalCursorPlan {
                primary_column: "id".into(),
                fallback_column: None,
                mode: Default::default(),
                settle: None,
            });
        plan.destination.path = Some(dir.path().to_string_lossy().into_owned());
        std::fs::write(
            dir.path().join("manifest.json"),
            "{\"manifest_version\": 1, \"run_id\": \"r\", \"export_name\": \"orders\", \
             \"export_family\": \"orders\", \"mode\": \"incremental\", \"started_at\": \"\", \
             \"finished_at\": \"\", \"status\": \"success\", \
             \"source\": {\"engine\": \"postgres\", \"extraction\": {\"strategy\": \"incremental\", \"cursor_high\": \"40\"}}, \
             \"destination\": {\"kind\": \"local\", \"uri\": \"x\"}, \"format\": \"parquet\", \
             \"compression\": \"zstd\", \"schema_fingerprint\": \"\", \"row_count\": 0, \
             \"part_count\": 0, \"parts\": []}",
        )
        .unwrap();
        let verdict = |stored: Option<&str>| {
            let s = crate::state::StateStore::open_in_memory().unwrap();
            if let Some(v) = stored {
                s.update_with_column(&plan.progress_key(), v).unwrap();
            }
            let progress = s.claim(plan.progress_key()).unwrap();
            refuse_a_cursor_past_the_manifest(&plan, &progress)
                .err()
                .map(|e| {
                    assert_eq!(crate::error::classify_exit(&e), 5);
                    crate::error::error_code(&e).map(str::to_owned)
                })
        };
        assert_eq!(
            verdict(Some("42")),
            Some(Some("RIVET_STATE_CURSOR_PAST_MANIFEST".into())),
            "past cursor_high"
        );
        assert_eq!(verdict(Some("40")), None, "at cursor_high");
        assert_eq!(verdict(Some("39")), None, "below cursor_high");
        assert_eq!(verdict(None), None, "no stored cursor");
    }
}
