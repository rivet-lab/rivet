//! The run-status row: opened before the first write, closed once.

use crate::error::Result;
use crate::pipeline::summary::RunSummary;
use crate::pipeline::{chunked, dead_parts, finalize};
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::state::{ProgressClaim, ReadRange, StateStore};

/// Open the run-status row of a run at its START, refused by code when the state does not take it.
pub(crate) fn ledger_begin_run(
    state: &StateStore,
    export_name: &str,
    source_key: &str,
    destination: &crate::config::DestinationConfig,
    run_id: &str,
) -> Result<String> {
    let prefix = finalize::destination_uri_for_manifest(destination);
    let started_at = chrono::Utc::now().to_rfc3339();
    if let Err(e) =
        state
            .runs()
            .begin_run_under_lease(run_id, export_name, source_key, &prefix, &started_at)
    {
        let stop = state_not_writable(export_name, &e);
        if seeded!("unwritable-state-run-exports", false, true) {
            return Err(stop);
        }
        log::warn!(target: "rivet_pipeline::pipeline::job", "{stop:#}");
    }
    Ok(started_at)
}

/// The interrupted run whose parts this run adopts instead of reading their rows again.
fn continued_run(plan: &ResolvedRunPlan, progress: &ProgressClaim<'_>) -> Result<Option<String>> {
    match &plan.strategy {
        ExtractionStrategy::Chunked(cp) if cp.checkpoint => {
            Ok(progress.chunk_run()?.map(|(run_id, _)| run_id))
        }
        ExtractionStrategy::Keyset(_) => progress.resume_run_id(),
        ExtractionStrategy::Chunked(_)
        | ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::TimeWindow { .. } => Ok(None),
    }
}

/// [`begin_batch_run`] for a run that holds `progress`, keeping the parts of the run it continues.
pub(super) fn begin_claimed_run(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    export_family: &str,
    run_id: &str,
    progress: &ProgressClaim<'_>,
) -> Result<()> {
    let continued = continued_run(plan, progress)?;
    begin_batch_run(state, plan, export_family, run_id, continued.as_deref())
}

/// Mark a batch run `running` at its START: the parts of the runs it closes are removed, then its ledger row, then its running marker.
pub(crate) fn begin_batch_run(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    export_family: &str,
    run_id: &str,
    continued: Option<&str>,
) -> Result<()> {
    let found = dead_parts::unfinished_runs(state, plan)?;
    dead_parts::abort_dead_uploads(&found, &plan.export_name, &plan.destination);
    seeded!(
        "dead-parts-read-after-their-row-closes",
        (),
        dead_parts::remove_dead_parts(&found, state, plan, export_family, continued)?
    );
    let started_at = ledger_begin_run(
        state,
        &plan.export_name,
        &plan.source.state_key(),
        &plan.destination,
        run_id,
    )?;
    seeded!(
        "dead-parts-read-after-their-row-closes",
        dead_parts::remove_dead_parts(
            &dead_parts::unfinished_runs(state, plan)?,
            state,
            plan,
            export_family,
            continued
        )?,
        ()
    );
    finalize::write_running_manifest(plan, export_family, run_id, &started_at);
    Ok(())
}

/// The run lease of a `mode: cdc` export, refused by code while a live process holds it.
pub(super) fn cdc_run_lease<'s>(
    state: &'s StateStore,
    export: &str,
    source: &str,
) -> Result<crate::state::LoadLease<'s>> {
    match chunked::try_run_lease(state, export, source) {
        Ok(Some(lease)) => Ok(lease),
        Ok(None) => crate::rivet_bail!(
            crate::error::codes::STATE_RUN_IN_PROGRESS,
            "{}",
            chunked::live_run_refusal(
                export,
                state.runs().newest_running_run(export, source)?.as_deref(),
                false
            )
        ),
        Err(e) => Err(state_not_writable(export, &e)),
    }
}

/// The refusal of a run whose state store does not take a write, asked of `state` with nothing kept.
pub(crate) fn refuse_an_unwritable_state(state: &StateStore, export_name: &str) -> Result<()> {
    state
        .progress()
        .refuses_a_write()
        .map_err(|e| match crate::error::named_code(&e) {
            Some(_) => e,
            None => state_not_writable(export_name, &e),
        })
}

/// The refusal of a run whose state store did not take its first write.
pub(super) fn state_not_writable(export_name: &str, cause: &anyhow::Error) -> anyhow::Error {
    crate::error::coded_over(
        crate::error::codes::STATE_NOT_WRITABLE,
        format!(
            "export '{export_name}': the state database did not take this run's first write \
             ({cause:#}). A run that cannot store its progress delivers the same rows again on \
             the next run, so the export did not start and nothing was written to the \
             destination. Make the state database writable and run again."
        ),
        cause,
    )
}

/// Transition a run to its terminal status in the run-status ledger at finalize.
pub(super) fn ledger_finish_owned_runs(
    state: &StateStore,
    export_name: &str,
    opened_as: &str,
    summary: &RunSummary,
) {
    let finished_at = chrono::Utc::now().to_rfc3339();
    let (run_id, status) = (&summary.run_id, &summary.status);
    let range = ReadRange {
        low: summary.cursor_low.as_deref(),
        high: summary.cursor_high.as_deref(),
        schema_fingerprint: summary.schema_fingerprint.as_deref(),
    };
    let close = |opened_as| {
        crate::state::ContinuedRun::new(state, run_id, opened_as).finish(
            status,
            &finished_at,
            &range,
        )
    };
    let closed = seeded!(
        "continued-run-recorded-twice",
        close(run_id).and_then(|()| state.runs().finish_run(opened_as, status, &finished_at)),
        close(opened_as)
    );
    if let Err(e) = closed {
        log::warn!(target: "rivet_pipeline::pipeline::job", "export '{export_name}': run-status finish failed: {e:#}");
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::dead_parts;
    use crate::pipeline::job::ledger::{
        begin_batch_run, begin_claimed_run, continued_run, ledger_finish_owned_runs,
        refuse_an_unwritable_state,
    };
    use crate::pipeline::job::test_support::{
        anchored_state, chunked_plan_with_quality, claimed, keyset_plan,
    };
    use crate::plan::ExtractionStrategy;
    use crate::state::StateStore;

    /// A resume that ADOPTS a prior run's id must still close the row the ledger was opened under.
    #[test]
    fn an_adopted_run_id_does_not_strand_the_row_the_ledger_opened() {
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let export = "orders";
        let opened_as = "run_new";
        let adopted = "run_crashed";

        let prefix = "file:///out";
        for rid in [adopted, opened_as] {
            state
                .runs()
                .begin_run(rid, export, prefix, "2026-01-01T00:00:00Z")
                .expect("open a run-status row");
        }
        assert_eq!(
            state.runs().active_run_ids_on_prefix(prefix).unwrap().len(),
            2,
            "fixture is inert — two open rows are the whole point"
        );

        let summary = crate::pipeline::summary::RunSummary {
            run_id: adopted.into(),
            export_name: export.into(),
            status: "success".into(),
            ..Default::default()
        };
        ledger_finish_owned_runs(&state, export, opened_as, &summary);

        let still_active = state.runs().active_run_ids_on_prefix(prefix).unwrap();
        assert!(
            still_active.is_empty(),
            "these run(s) are still marked active after the run ended: {still_active:?} — a \
             permanently running row makes gc_orphans defer this prefix forever, with no later \
             run to supersede it"
        );
        let rows = state.runs().recent_run_status(10, false).unwrap();
        let rows: Vec<_> = rows.iter().map(|r| (&*r.run_id, &*r.status)).collect();
        assert_eq!(rows, [(adopted, "success")], "one delivery is one run");
    }

    /// The row of a continued run takes the place of the attempt that ended it: a run refused in between is older, and a lost row of the continued run leaves the attempt's own.
    #[test]
    fn a_continued_run_is_the_newest_run_of_its_export() {
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let (export, prefix) = ("orders", "file:///out");
        let open = |rid: &str, second: u8| {
            let at = format!("2026-01-01T00:00:0{second}Z");
            state.runs().begin_run(rid, export, prefix, &at).unwrap();
        };
        open("crashed", 1);
        open("refused", 2);
        state.runs().finish_run("refused", "failed", "x").unwrap();
        open("attempt", 3);
        let ended = |run_id: &str| crate::pipeline::summary::RunSummary {
            run_id: run_id.into(),
            export_name: export.into(),
            status: "success".into(),
            ..Default::default()
        };
        ledger_finish_owned_runs(&state, export, "attempt", &ended("crashed"));
        let scope = crate::state::RunScope::new(export, "pg://h/db");
        let newest = state.runs().newest_run(scope).unwrap();
        assert_eq!(newest, Some(("crashed".into(), "success".into())));

        open("next", 4);
        ledger_finish_owned_runs(&state, export, "next", &ended("lost"));
        let newest = state.runs().newest_run(scope).unwrap();
        assert_eq!(newest, Some(("next".into(), "success".into())));
    }

    #[test]
    fn a_run_goes_on_with_the_run_its_own_strategy_resumes() {
        let keyset = keyset_plan(false);
        let st = anchored_state(&keyset);
        let on = continued_run(&keyset, &claimed(&st, &keyset)).unwrap();
        assert_eq!(on.as_deref(), Some("r1"), "a keyset run");

        let plain = chunked_plan_with_quality(None);
        let mut kept = plain.clone();
        if let ExtractionStrategy::Chunked(cp) = &mut kept.strategy {
            cp.checkpoint = true;
        }
        let st = StateStore::open_in_memory().unwrap();
        st.chunk_runs()
            .create_chunk_run("c1", "orders", "h", 3)
            .unwrap();
        let progress = claimed(&st, &kept);
        let on = continued_run(&kept, &progress).unwrap();
        assert_eq!(on.as_deref(), Some("c1"), "a checkpointed chunk run");
        let on = continued_run(&plain, &progress).unwrap();
        assert_eq!(on, None, "a chunk run without its checkpoint");
    }

    #[test]
    fn a_claimed_run_is_recorded_running_at_its_start() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = keyset_plan(false);
        plan.destination.path = Some(dir.path().to_string_lossy().into_owned());
        let st = anchored_state(&plan);
        begin_claimed_run(&st, &plan, "orders", "r2", &claimed(&st, &plan)).unwrap();
        let found = dead_parts::unfinished_runs(&st, &plan).unwrap();
        let running: Vec<&str> = found.running().map(|run| run.run_id.as_str()).collect();
        assert_eq!(running, ["r2"]);
    }

    /// The runs that died or failed are read once, whatever looks for what they left.
    #[test]
    fn a_run_that_begins_reads_the_unfinished_runs_once() {
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let out = tempfile::tempdir().unwrap();
        let mut plan = chunked_plan_with_quality(None);
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        for (run, asked) in [("run_first", 1), ("run_second", 1), ("run_third", 2)] {
            let sent = crate::state::StateStore::sent_by(|| {
                begin_batch_run(&state, &plan, "orders", run, None).expect("a writable state");
            });
            let reads = sent.iter().filter(|q| q.starts_with("SELECT"));
            assert_eq!(reads.count(), asked, "{run}: {sent:?}");
        }
    }

    #[test]
    fn a_run_that_begins_closes_the_running_rows_of_the_runs_that_died_before_it() {
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let out = tempfile::tempdir().unwrap();
        let mut plan = chunked_plan_with_quality(None);
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        begin_batch_run(&state, &plan, "orders", "run_dead", None).expect("a writable state");
        begin_batch_run(&state, &plan, "orders", "run_next", None).expect("a writable state");
        let rows = state.runs().recent_run_status(10, false).unwrap();
        let mut seen: Vec<(String, String)> =
            rows.into_iter().map(|r| (r.run_id, r.status)).collect();
        seen.sort();
        assert_eq!(
            seen,
            [
                ("run_dead".to_string(), "interrupted".to_string()),
                ("run_next".to_string(), "running".to_string())
            ]
        );
    }

    /// The rehearsal of a run's first write refuses a state that takes none, by code, and passes a writable one.
    #[test]
    fn a_state_that_takes_no_write_is_refused_before_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("s.db");
        let state = crate::state::StateStore::open_at_path(&db).expect("a state DB");
        refuse_an_unwritable_state(&state, "orders").expect("a writable state");
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute_batch("ALTER TABLE run_status RENAME TO gone")
            .unwrap();
        let err = refuse_an_unwritable_state(&state, "orders").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_STATE_NOT_WRITABLE", 1);
    }

    #[test]
    fn a_state_that_refuses_the_first_write_refuses_the_run_before_the_ledger_row() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("s.db");
        let state = crate::state::StateStore::open_at_path(&db).expect("a state DB");
        let mut plan = chunked_plan_with_quality(None);
        plan.destination.path = Some(dir.path().join("out").display().to_string());
        let prefix = crate::pipeline::finalize::destination_uri_for_manifest(&plan.destination);
        begin_batch_run(&state, &plan, "orders", "run_ok", None).expect("a writable state");
        let open_runs = || {
            let mut ids: Vec<String> = state
                .runs()
                .active_run_ids_on_prefix(&prefix)
                .unwrap()
                .into_iter()
                .collect();
            ids.sort();
            ids
        };
        assert_eq!(
            open_runs(),
            ["run_ok"],
            "fixture: the first write is the run-status row"
        );

        rusqlite::Connection::open(&db)
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER no_runs BEFORE INSERT ON run_status \
                 BEGIN SELECT RAISE(ABORT, 'the state is not writable'); END;",
            )
            .unwrap();
        let err = begin_batch_run(&state, &plan, "orders", "run_refused", None).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_NOT_WRITABLE")
        );
        assert_eq!(crate::error::classify_exit(&err), 1);
        let said = err.to_string();
        assert!(
            said.starts_with(
                "export 'orders': the state database did not take this run's first write (the \
                 state is not writable"
            ),
            "{said}"
        );
        assert!(
            said.ends_with(
                "so the export did not start and nothing was written to the destination. Make \
                 the state database writable and run again."
            ),
            "{said}"
        );
        assert_eq!(open_runs(), ["run_ok"]);
    }
}
