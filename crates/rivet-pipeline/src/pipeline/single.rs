//! **Layer: Execution** (with bounded persistence writes)

use std::time::Duration;

use crate::error::codes::STATE_BACKEND_FAILED;
use crate::error::{Outage, Result, registered_code};
use crate::journal::RunEvent;
use crate::pipeline::BatchRunner;
use crate::pipeline::RunSummary;
use crate::pipeline::chunked::{self, attempt};
use crate::pipeline::chunked::{run_chunked_sequential, run_chunked_sequential_checkpoint};
use crate::pipeline::finalize;
use crate::pipeline::job::meta_conn::MetaConn;
use crate::pipeline::keyset;
use crate::pipeline::open_columns::TypesFrom;
use crate::pipeline::retry;
use crate::pipeline::retry::{RetryClass, classify_error};
use crate::pipeline::run_store;
use crate::pipeline::unit_driver;
use crate::pipeline::unit_driver::runner_of;
use crate::plan::ResolvedRunPlan;
use crate::source::{self, Source};
use crate::state::StateStore;

/// Say why the export is read again, then wait as long as its last error asks.
fn wait_before_retry(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    attempt: u32,
    last_err: Option<&anyhow::Error>,
) {
    let class = last_err
        .map(classify_error)
        .unwrap_or(RetryClass::Permanent);
    if class.needs_reconnect() {
        summary.reconnects += 1;
    }
    let backoff = retry::retry_backoff_ms(retry::RETRY_BACKOFF_MS, attempt, class.extra_delay_ms());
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
            .map(crate::redact::redact_error)
            .unwrap_or_default(),
    );
    summary.journal.record(RunEvent::RetryAttempted {
        attempt,
        reason: last_err
            .map(crate::redact::redact_error)
            .unwrap_or_default(),
        backoff_ms: backoff,
    });
    std::thread::sleep(Duration::from_millis(backoff));
}

pub(crate) fn run_with_reconnect(
    meta: &mut MetaConn<'_>,
    (state, types): (&StateStore, TypesFrom<'_>),
    progress: &crate::state::ProgressClaim<'_>,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    (config_path, configured_as): (&str, &str),
    chunk_source: chunked::ChunkSource,
) -> Result<()> {
    let assembly = meta.assembly();
    let engines = assembly.engines;
    let mut last_err: Option<anyhow::Error> = None;
    let before_first_attempt = summary.clone();

    for attempt in 0..=plan.tuning.max_retries {
        summary.ledger = Default::default();
        if attempt > 0 {
            reset_for_retry(summary, &before_first_attempt);
            summary.retries = attempt;
            wait_before_retry(plan, summary, attempt, last_err.as_ref());
        }

        let opened = match attempt {
            0 => meta.lend_to_read(),
            _ => engines.create_source(&plan.source),
        };
        let mut src = match opened.and_then(|src| bound_to(plan, src)) {
            Ok(s) => s,
            Err(e) => {
                if should_fail_fast_on_connect(attempt, &e) {
                    return Err(cannot_reach(e, config_path));
                }
                if retry::should_retry(retry::Attempt {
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
                return Err(e);
            }
        };

        match run_export(
            Reader {
                assembly,
                src: &mut src,
                types,
            },
            state,
            progress,
            plan,
            summary,
            config_path,
            chunk_source.clone(),
        ) {
            Ok(()) => {
                meta.take_back(src);
                return Ok(());
            }
            Err(e) => match decide_export_retry(
                (attempt, plan.tuning.max_retries),
                summary,
                (plan, configured_as),
                &e,
            ) {
                ExportRetry::Retry => last_err = Some(e),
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

/// Whether a unit of this attempt spent retries of its own: the whole read is not repeated on top of them.
fn a_unit_was_retried(retries: u32, attempt: u32) -> bool {
    retries > attempt
}

/// Should a CONNECT failure end the run immediately, before any backoff?
pub(super) fn should_fail_fast_on_connect(attempt: u32, e: &anyhow::Error) -> bool {
    attempt == 0 && is_port_closed(e)
}

/// `e` as the run reports a source whose port is closed.
pub(super) fn cannot_reach(e: anyhow::Error, config_path: &str) -> anyhow::Error {
    e.context(format!(
        "cannot reach the source — run `rivet doctor -c {config_path}` to diagnose (is the host/port right and the server up?)"
    ))
}

/// What the run does about `err` of its read: only a read of one query cannot tell which rows a delivered file left missing.
fn decide_export_retry(
    (attempt, max_retries): (u32, u32),
    summary: &RunSummary,
    (plan, configured_as): (&ResolvedRunPlan, &str),
    err: &anyhow::Error,
) -> ExportRetry {
    if attempt >= max_retries || !classify_error(err).is_transient() {
        return ExportRetry::BailOriginal;
    }
    let files_committed = summary.files_committed_here();
    if files_committed > 0 {
        if plan.strategy.reads_in_units() && seeded!("unit-read-refused-as-duplicate", false, true)
        {
            return ExportRetry::BailOriginal;
        }
        if seeded!(
            "state-failure-refused-as-duplicate",
            false,
            registered_code(err) == Some(STATE_BACKEND_FAILED)
        ) {
            return ExportRetry::BailOriginal;
        }
        return ExportRetry::BailDuplicateGuard(crate::error::coded(
            crate::error::codes::RUN_RETRY_WOULD_DUPLICATE,
            format!(
                "export '{export}': transient error after {files_committed} file(s) written to \
                 destination — this run does not read the source again (it would duplicate rows \
                 under its own files). Run `rivet run -c <config> --export {configured_as}` again: it \
                 delivers every row this run was to deliver, and the files this one wrote belong to \
                 no delivery. Original error: {err:#}",
                export = plan.export_name,
            ),
        ));
    }
    if a_unit_was_retried(summary.retries, attempt) {
        return ExportRetry::BailOriginal;
    }
    ExportRetry::Retry
}

/// The run's held reader and the assembly that opens a fresh one.
pub(crate) struct Reader<'a> {
    pub(crate) assembly: crate::pipeline::Assembly,
    pub(crate) src: &'a mut Box<dyn Source>,
    pub(crate) types: TypesFrom<'a>,
}

impl Reader<'_> {
    /// Read one unit of a run that reads several one after another. Once the run has delivered a part the unit has retries of its own, over a fresh connection that stays the reader's; before that the caller repeats the whole read.
    pub(super) fn read_unit<T>(
        &mut self,
        plan: &ResolvedRunPlan,
        unit: &str,
        summary: &mut RunSummary,
        mut read: impl FnMut(&mut dyn Source) -> Result<T>,
    ) -> Result<T> {
        if summary.files_committed_here() == 0 {
            return read(&mut **self.src);
        }
        let engines = self.assembly.engines;
        let src = std::cell::RefCell::new(&mut *self.src);
        let tally = attempt::RetryTally::default();
        let unit = attempt::run_with_retries(
            plan,
            unit,
            &tally,
            |attempt| {
                if !attempt::reuses_idle_connection(attempt) {
                    **src.borrow_mut() = fresh_source(engines, plan)?;
                }
                Ok(())
            },
            |()| read(&mut ***src.borrow_mut()),
            |()| {},
        );
        tally.fold_into(summary);
        unit
    }
}

/// A new connection to the source of `plan`, which reads its collection under the UUID the plan is bound to.
fn fresh_source(
    engines: crate::source::engine_interface::Engines,
    plan: &ResolvedRunPlan,
) -> Result<Box<dyn Source>> {
    bound_to(plan, engines.create_source(&plan.source)?)
}

/// `src` under the limits of `plan`, reading its collection under the UUID the plan is bound to.
fn bound_to(plan: &ResolvedRunPlan, mut src: Box<dyn Source>) -> Result<Box<dyn Source>> {
    src.limit_statements(plan.tuning.question_limits())?;
    if let Some((collection, incarnation)) = pinned_by(plan) {
        src.pin_incarnation(collection, incarnation);
    }
    Ok(src)
}

/// The collection `plan` reads and the UUID it is bound to, if it is.
fn pinned_by(plan: &ResolvedRunPlan) -> Option<(&str, &str)> {
    Some((
        crate::sql::strip_select_star_from(&plan.base_query)?,
        plan.collection_incarnation.as_deref()?,
    ))
}

/// The one query a non-chunked `plan` reads, refused for a source that has none.
fn single_query(plan: &ResolvedRunPlan) -> Result<crate::sql::Statement> {
    plan.strategy
        .resolve_query(
            &plan.base_query,
            plan.source.source_type,
            plan.window_day.get(),
        )
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_RUN_INVARIANT,
                format!(
                    "export '{}': a {} source has no single query for this mode",
                    plan.export_name,
                    plan.source.source_type.label()
                ),
            )
        })
}

pub(crate) fn run_export(
    Reader {
        assembly,
        src,
        types,
    }: Reader<'_>,
    state: &StateStore,
    progress: &crate::state::ProgressClaim<'_>,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    config_path: &str,
    chunk_source: chunked::ChunkSource,
) -> Result<()> {
    summary.state_backed = true;

    match runner_of(plan) {
        BatchRunner::ChunkedSequentialCheckpoint | BatchRunner::ChunkedParallelCheckpoint => {
            return run_chunked_sequential_checkpoint(
                Reader {
                    assembly,
                    src,
                    types,
                },
                state,
                plan,
                summary,
                config_path,
                chunk_source,
                progress,
            );
        }
        BatchRunner::ChunkedSequential | BatchRunner::ChunkedParallel => {
            let reader = Reader {
                assembly,
                src,
                types,
            };
            return run_chunked_sequential(reader, plan, summary, Some(state), chunk_source);
        }
        BatchRunner::KeysetParallel => {
            return keyset::parallel::run_keyset_parallel(
                assembly.engines,
                &mut **src,
                plan,
                summary,
                Some(state),
                progress,
            );
        }
        BatchRunner::KeysetSequential => {
            let reader = Reader {
                assembly,
                src,
                types,
            };
            return keyset::run_keyset(reader, plan, summary, Some(state), progress);
        }
        BatchRunner::Single => {}
    }

    let cursor_state = if plan.strategy.needs_cursor_state() {
        Some(progress.cursor()?)
    } else {
        None
    };
    let query = single_query(plan)?;

    run_single_export(
        &mut **src,
        &query,
        cursor_state.as_ref(),
        plan,
        (Some(state), types),
        summary,
    )
}

/// Refuse a stored cursor past the `cursor_high` of the destination's last success manifest.
pub(super) fn refuse_a_cursor_past_the_manifest(
    plan: &ResolvedRunPlan,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<()> {
    refuse_past_the_manifest(plan, continued_cursor(progress)?, Outage::Stops)
}

/// The stored cursor a clean run of `progress` goes on from, `None` when it continues an interrupted run or none is stored.
pub(super) fn continued_cursor(
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<Option<String>> {
    if !progress.key().continues_high_water || progress.resume_run_id()?.is_some() {
        return Ok(None);
    }
    Ok(progress.cursor()?.last_cursor_value)
}

/// Refuse to go on from `stored` when it is past what the destination's last success manifest names; `outage` is for a destination that does not answer.
pub(super) fn refuse_past_the_manifest(
    plan: &ResolvedRunPlan,
    stored: Option<String>,
    outage: Outage,
) -> Result<()> {
    let Some(stored) = stored else {
        return Ok(());
    };
    let export = &plan.export_name;
    let Some(high) = crate::error::or_unguarded(
        &format!(
            "export '{export}': comparing its stored cursor with the manifest at the destination"
        ),
        finalize::last_success_cursor_high(&plan.destination, export),
        outage,
    )?
    .flatten() else {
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
    query: &crate::sql::Statement,
    cursor: Option<&crate::types::CursorState>,
    plan: &ResolvedRunPlan,
    (state, types): (Option<&StateStore>, TypesFrom<'_>),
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
        plan.catalog_query.as_ref()
    ))
    .with_incremental(plan.strategy.incremental_plan())
    .with_cursor(seeded!(
        "incremental-read-ignores-the-stored-cursor",
        None,
        cursor
    ));

    let Some(sealed) = unit_driver::drive_unit(src, plan, summary, (state, types), &request)?
    else {
        return Ok(());
    };

    if let (Some(last_val), Some(st)) = (&sealed.last_cursor_value, state) {
        let prior_low = st
            .cursors()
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
        run_store::RunStore::finalize(state, plan, summary)
            .with_cursor(cursor.clone())
            .with_progression(run_store::Progression::Incremental { last_value: cursor })
            .commit()?;
    }
    Ok(())
}

/// Whether `e` is a connect to an address that nothing answers.
fn is_port_closed(e: &anyhow::Error) -> bool {
    crate::error::connect_failure(e).is_some_and(crate::error::ConnectFailed::is_dead_address)
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::error::codes::STATE_BACKEND_FAILED;
    use crate::journal::RunEvent;
    use crate::pipeline::open_columns::TypesFrom;
    use crate::pipeline::single::{
        ExportRetry, Reader, a_unit_was_retried, cursor_is_past, decide_export_retry,
        is_port_closed, pinned_by, refuse_a_cursor_past_the_manifest, run_single_export,
        should_fail_fast_on_connect, single_query,
    };
    use crate::pipeline::{RunSummary, single};
    use crate::plan::ResolvedRunPlan;
    use crate::plan::test_support::test_plan;
    use crate::source::Source;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    use crate::config::SourceConfig;

    /// A time window over a source without SQL is refused by code, not a panic.
    #[test]
    fn a_time_window_over_a_source_without_sql_is_refused_by_code() {
        let mut plan = test_plan();
        plan.strategy = crate::plan::ExtractionStrategy::TimeWindow {
            column: "at".into(),
            column_type: crate::config::TimeColumnType::Timestamp,
            days_window: 7,
        };
        assert!(single_query(&plan).unwrap().contains("at"));
        plan.source.source_type = crate::config::SourceType::Mongo;
        let err = single_query(&plan).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_RUN_INVARIANT", 6);
    }

    /// Source that emits no schema and no batches → sink sees 0 rows.
    fn empty_source() -> crate::source::catalog::scripted::ScriptedSource {
        crate::source::catalog::scripted::ScriptedSource::default().exports_nothing()
    }

    /// Source that emits `n` rows with a single `id: Int64` column.
    fn row_source(n: i64) -> crate::source::catalog::scripted::ScriptedSource {
        crate::source::catalog::scripted::ScriptedSource::default().export_with(move |_, sink| {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            sink.on_schema(Arc::clone(&schema))?;
            if n > 0 {
                let ids: Vec<i64> = (0..n).collect();
                let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids))])
                    .map_err(|e| test_anyhow!("{e}"))?;
                sink.on_batch(&batch)?;
            }
            Ok(())
        })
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
        let result = run_single_export(
            src,
            &crate::sql::Statement::in_test("SELECT 1"),
            None,
            plan,
            (None, TypesFrom::Question),
            &mut summary,
        );
        (result, summary)
    }

    /// A connection lost as it is given the limits of the read is opened again, like one that could not connect.
    #[test]
    fn a_connection_lost_before_the_read_is_retried() {
        let mut plan = minimal_plan();
        plan.tuning.max_retries = 1;
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let progress = state.progress().claim(plan.progress_key()).unwrap();
        let mut lost = empty_source();
        lost.limited = Box::new(|| {
            let cut = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
            Err(anyhow::Error::uncoded(cut))
        });
        let mut summary = RunSummary::new(&plan);
        single::run_with_reconnect(
            &mut crate::pipeline::job::meta_conn::MetaConn::holding(&plan.source, lost),
            (&state, TypesFrom::Question),
            &progress,
            &plan,
            &mut summary,
            ("c.yaml", "e"),
            crate::pipeline::chunked::ChunkSource::Detect,
        )
        .expect_err("the test engine opens no second connection");
        assert_eq!(summary.retries, 1);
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
        s.adopted = ["p", "q", "r"].map(String::from).into();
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
        single::reset_for_retry(&mut s, &base);
        assert_eq!(
            (s.total_rows, s.files_committed, s.adopted.len()),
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
            adopted: ["p", "q", "r"].map(String::from).into(),
            ..Default::default()
        };
        assert_eq!(s.files_committed_here(), 0);
        s.files_committed = 5;
        assert_eq!(s.files_committed_here(), 2);
    }

    #[test]
    fn zero_rows_no_skip_empty_succeeds() {
        let plan = minimal_plan();
        let (result, summary) = run(&mut empty_source(), &plan);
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
        let (result, summary) = run(&mut row_source(3), &plan);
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
        use crate::pipeline::{UnitPhase, unit_driver::reached};
        let out = tempfile::tempdir().unwrap();
        let mut plan = minimal_plan();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        let _ = reached::take();
        let (result, _) = run(&mut row_source(3), &plan);
        result.unwrap();
        assert_eq!(
            reached::take(),
            [
                UnitPhase::SourceRead,
                UnitPhase::FileWrite,
                UnitPhase::ManifestUpdate
            ]
        );
        let (result, _) = run(&mut empty_source(), &plan);
        result.unwrap();
        assert_eq!(
            reached::take(),
            [UnitPhase::SourceRead],
            "a unit with no row has no file to crash after"
        );
    }

    fn transient_err() -> anyhow::Error {
        crate::test_stub::socket_failed(
            std::io::ErrorKind::ConnectionReset,
            "connection reset by peer",
        )
    }

    fn permanent_err() -> anyhow::Error {
        test_anyhow!("permission denied for table users")
    }

    /// The CONNECT decisions, which `is_port_closed`'s own test does not reach.
    #[test]
    fn a_dead_endpoint_bails_on_the_first_attempt_and_a_blip_still_retries() {
        let dead = connect_failed(std::io::ErrorKind::ConnectionRefused);

        assert!(
            should_fail_fast_on_connect(0, &dead),
            "nothing is listening — the ~14s of escalating backoff buys the same error"
        );
        assert!(
            !should_fail_fast_on_connect(0, &connect_failed(std::io::ErrorKind::ConnectionReset)),
            "a RESET mid-handshake recovers; failing fast on it turns a blip into a failed run"
        );
        assert!(
            !should_fail_fast_on_connect(1, &dead),
            "past the first attempt the backoff is already spent — the fast path is pointless"
        );
    }

    /// A unit has retries of its own only once the run has delivered a part; before that its first error goes back to the caller.
    #[test]
    fn a_unit_is_read_again_only_after_a_delivered_part() {
        let mut plan = test_plan();
        plan.tuning.max_retries = 1;
        let read = |delivered: usize| {
            let mut summary = RunSummary {
                files_committed: delivered,
                ..RunSummary::default()
            };
            let mut src: Box<dyn Source> = Box::new(empty_source());
            let mut reads = 0;
            let reset =
                || crate::test_stub::socket_failed(std::io::ErrorKind::ConnectionReset, "reset");
            let out: Result<()> = Reader {
                assembly: crate::pipeline::TEST_ASSEMBLY,
                src: &mut src,
                types: TypesFrom::Question,
            }
            .read_unit(&plan, "chunk 1", &mut summary, |_| {
                reads += 1;
                Err(reset())
            });
            assert!(out.is_err());
            (reads, summary.retries, summary.reconnects)
        };
        assert_eq!(read(0), (1, 0, 0));
        assert_eq!(read(1), (1, 1, 1), "the retry dials, which fails offline");
    }

    /// A run whose unit spent its own retries is not read again from the start, or `max_retries` would count twice.
    #[test]
    fn a_read_whose_unit_was_retried_is_not_repeated() {
        assert!(!a_unit_was_retried(0, 0));
        assert!(!a_unit_was_retried(2, 2));
        assert!(a_unit_was_retried(3, 0));
        assert!(a_unit_was_retried(3, 2));
        let d = decide_export_retry(
            (0, 3),
            &attempted(3, 0),
            (&named("orders"), "orders"),
            &transient_err(),
        );
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    /// A plan of the export `name`.
    fn named(name: &str) -> ResolvedRunPlan {
        ResolvedRunPlan {
            export_name: name.into(),
            ..test_plan()
        }
    }

    /// A summary of a run in its attempt `retries` that delivered `files_committed` parts.
    fn attempted(retries: u32, files_committed: usize) -> RunSummary {
        RunSummary {
            files_committed,
            retries,
            ..RunSummary::default()
        }
    }

    /// Only a whole collection read under a known UUID is pinned.
    #[test]
    fn a_plan_pins_the_collection_it_reads_to_its_uuid() {
        let plan = |query: &str, uuid: Option<&str>| ResolvedRunPlan {
            base_query: crate::sql::Statement::in_test(query),
            collection_incarnation: uuid.map(String::from),
            ..test_plan()
        };
        assert_eq!(
            pinned_by(&plan("SELECT * FROM orders", Some("ab"))),
            Some(("orders", "ab"))
        );
        assert_eq!(pinned_by(&plan("SELECT * FROM orders", None)), None);
        assert_eq!(pinned_by(&plan("SELECT 1", Some("ab"))), None);
    }

    #[test]
    fn decide_retry_transient_with_budget_and_no_files_retries() {
        let d = decide_export_retry(
            (0, 3),
            &attempted(0, 0),
            (&named("orders"), "orders"),
            &transient_err(),
        );
        assert!(matches!(d, ExportRetry::Retry), "got: {d:?}");
    }

    #[test]
    fn decide_retry_transient_after_files_committed_is_duplicate_guard() {
        let err = transient_err();
        let d = decide_export_retry((1, 3), &attempted(1, 2), (&named("orders"), "orders"), &err);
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
                assert!(
                    s.contains("Run `rivet run -c <config> --export orders` again"),
                    "must name the way out: {s}"
                );
                assert!(
                    s.contains("connection reset"),
                    "must chain the original error: {s}"
                );
            }
            other @ (ExportRetry::Retry | ExportRetry::BailOriginal) => {
                panic!("expected BailDuplicateGuard, got {other:?}")
            }
        }
    }

    /// A chunk or page that failed past its retries says what failed: the read knows which units are missing.
    #[test]
    fn a_unit_that_failed_after_files_keeps_its_own_error() {
        let mut plan = named("orders");
        plan.strategy = crate::plan::ExtractionStrategy::Chunked(crate::plan::ChunkedPlan {
            column: "id".into(),
            chunk_size: 10,
            chunk_count: None,
            parallel: 1,
            by_days: None,
            checkpoint: false,
            max_attempts: 1,
        });
        let whose = (&plan, "orders");
        let d = decide_export_retry((1, 3), &attempted(1, 2), whose, &transient_err());
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
        let d = decide_export_retry((0, 3), &attempted(0, 0), whose, &transient_err());
        assert!(matches!(d, ExportRetry::Retry), "got: {d:?}");
    }

    /// A state database that failed after a file is told by its own code, whose exit asks for the next run.
    #[test]
    fn a_state_failure_after_files_is_not_a_duplicate_to_look_into() {
        let full = std::io::Error::from(std::io::ErrorKind::TimedOut);
        let err = anyhow::Error::met(&STATE_BACKEND_FAILED, &crate::error::NO_DRIVER, full);
        assert!(crate::error::retry::classify_error(&err).is_transient());
        let d = decide_export_retry((0, 3), &attempted(0, 2), (&named("orders"), "orders"), &err);
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
        let d = decide_export_retry((0, 3), &attempted(0, 0), (&named("orders"), "orders"), &err);
        assert!(matches!(d, ExportRetry::Retry), "got: {d:?}");
    }

    #[test]
    fn duplicate_guard_is_typed_data_integrity_exit_3() {
        let err = transient_err();
        let d = decide_export_retry((1, 3), &attempted(1, 2), (&named("orders"), "orders"), &err);
        let synth = match d {
            ExportRetry::BailDuplicateGuard(e) => e,
            other @ (ExportRetry::Retry | ExportRetry::BailOriginal) => {
                panic!("expected BailDuplicateGuard, got {other:?}")
            }
        };
        crate::error::assert_coded(&synth, "RIVET_RUN_RETRY_WOULD_DUPLICATE", 3);
        let said = synth.to_string();
        assert!(
            said.contains("`rivet run -c <config> --export orders` again"),
            "{said}"
        );
    }

    #[test]
    fn decide_retry_a_quality_stop_named_like_a_timeout_bails_original() {
        let err: anyhow::Error = crate::error::coded(
            crate::error::codes::RUN_QUALITY_FAILED,
            crate::quality::failure_message(
                "session_timeouts",
                &["column 'timeout_ms': 3 duplicate values"],
            ),
        );
        let d = decide_export_retry(
            (0, 3),
            &attempted(0, 0),
            (&named("session_timeouts"), "session_timeouts"),
            &err,
        );
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    #[test]
    fn decide_retry_transient_after_budget_exhausted_bails_original() {
        let d = decide_export_retry(
            (3, 3),
            &attempted(3, 0),
            (&named("orders"), "orders"),
            &transient_err(),
        );
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    #[test]
    fn decide_retry_permanent_error_bails_immediately_regardless_of_budget() {
        let d = decide_export_retry(
            (0, 3),
            &attempted(0, 0),
            (&named("orders"), "orders"),
            &permanent_err(),
        );
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    #[test]
    fn decide_retry_permanent_error_after_files_does_not_synthesise_duplicate_guard() {
        let d = decide_export_retry(
            (0, 3),
            &attempted(0, 5),
            (&named("orders"), "orders"),
            &permanent_err(),
        );
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    #[test]
    fn decide_retry_zero_max_retries_never_retries() {
        let d = decide_export_retry(
            (0, 0),
            &attempted(0, 0),
            (&named("orders"), "orders"),
            &transient_err(),
        );
        assert!(matches!(d, ExportRetry::BailOriginal), "got: {d:?}");
    }

    /// A dead address is a closed port or a host that does not resolve; a cut or silent connection, and a refused connect that is no dial, are not.
    #[test]
    fn is_port_closed_fast_bails_dead_endpoints_not_transient_blips() {
        use std::io::ErrorKind as K;
        assert!(is_port_closed(&connect_failed(K::ConnectionRefused)));
        assert!(is_port_closed(&connect_failed(K::Other)));
        for blip in [K::ConnectionReset, K::BrokenPipe, K::TimedOut] {
            assert!(!is_port_closed(&connect_failed(blip)), "{blip:?}");
        }
        let undialled = crate::test_stub::socket_failed(K::ConnectionRefused, "x");
        assert!(!is_port_closed(&undialled));
    }

    /// The failed dial of a host that does not resolve whose socket ended with `kind`.
    fn connect_failed(kind: std::io::ErrorKind) -> anyhow::Error {
        let url = "postgresql://rivet-no-such-host.invalid:5432/db";
        rivet_core::facade::unreachable::dial_failed(url, kind).context("outer")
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
        use crate::pipeline::finalize::last_success_cursor_high;
        let dir = tempfile::tempdir().unwrap();
        let dest = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        assert_eq!(
            last_success_cursor_high(&dest, "orders").unwrap(),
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
            last_success_cursor_high(&dest, "orders")
                .unwrap()
                .as_deref(),
            Some("40")
        );
        write("failed", "orders", Some("40"));
        assert_eq!(
            last_success_cursor_high(&dest, "orders").unwrap(),
            None,
            "not a success"
        );
        write("success", "other", Some("40"));
        assert_eq!(
            last_success_cursor_high(&dest, "orders").unwrap(),
            None,
            "another export's"
        );
        write("success", "orders", None);
        assert_eq!(
            last_success_cursor_high(&dest, "orders").unwrap(),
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
                s.cursors()
                    .update_with_column(&plan.progress_key(), v)
                    .unwrap();
            }
            let progress = s.progress().claim(plan.progress_key()).unwrap();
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
