//! The cursor and the keyset anchor a finished run moves, keeps or releases.

use crate::error::Result;
use crate::pipeline::job::gates::validate_run_gate;
use crate::pipeline::job::meta_conn::MetaConn;
use crate::pipeline::manifest_writer::Delivery;
use crate::pipeline::single::commit_incremental_cursor;
use crate::pipeline::summary::RunSummary;
use crate::pipeline::{manifest_writer, refilled};
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::state::{ProgressClaim, StateStore};

/// What makes the next run able to store a cursor this one could not.
fn cursor_store_remedy(cursor: Option<&str>) -> &'static str {
    match cursor.is_some_and(|c| c.contains('\0')) {
        true => {
            "The cursor value holds a NUL character, which a PostgreSQL state database cannot \
             store: use a cursor column without it, or keep the state in SQLite."
        }
        false => "Repair the state database before the next run.",
    }
}

/// The failure of a run whose rows and manifest are durable and whose incremental `cursor` was not stored.
fn cursor_not_stored(
    kind: &str,
    export_name: &str,
    cursor: Option<&str>,
    cause: &anyhow::Error,
) -> anyhow::Error {
    crate::error::coded_over(
        crate::error::codes::STATE_CURSOR_NOT_STORED,
        format!(
            "{kind} '{export_name}': the rows are delivered and the manifest is written, but \
             the incremental cursor could not be stored ({cause:#}), so the next run delivers \
             the same rows again. {}",
            cursor_store_remedy(cursor)
        ),
        cause,
    )
}

/// Clear the keyset in-progress resume anchor after a SUCCESSFUL finalize.
pub(crate) struct RunOutcome<'a> {
    /// `result.is_err()` — the export/quality verdict, computed BEFORE the manifest is written.
    pub failed: bool,
    /// The runner returned `Ok`: every row was read before any post-data gate ran.
    pub data_complete: bool,
    /// What the manifest write left at the prefix.
    pub delivery: &'a Delivery,
}

/// Did a post-data gate (schema drift, quality) refuse a run whose runner had read every row?
fn refused_by_a_gate(o: &RunOutcome<'_>) -> bool {
    o.data_complete && o.failed
}

/// Whether the keyset resume anchor outlives the run.
pub(crate) fn keyset_anchor_survives(o: &RunOutcome<'_>, cursor_ran_ahead: bool) -> bool {
    if refused_by_a_gate(o) {
        return seeded!(
            "refused-run-adopted",
            cursor_ran_ahead || o.failed,
            cursor_ran_ahead
        );
    }
    o.failed || !o.delivery.delivered()
}

/// Whether the stored cursor sits on one of `run_id`'s own pages.
fn cursor_ran_ahead(progress: &ProgressClaim<'_>, plan: &ResolvedRunPlan, run_id: &str) -> bool {
    let ExtractionStrategy::Keyset(kp) = &plan.strategy else {
        return false;
    };
    if !kp.incremental {
        return false;
    }
    progress.cursor_is_a_page_of(run_id).unwrap_or(true)
}

/// What a refused run says when its anchor is kept because the stored cursor already moved.
fn ran_ahead_warning(export_name: &str, run_id: &str) -> String {
    format!(
        "export '{export_name}': refused run {run_id} cannot be read again — the stored cursor \
         already sits past pages it committed (a run interrupted under rivet 0.31 or earlier, or \
         one stopped right after its cursor moved), so the next run adopts those pages without \
         grading them. To have every row read and graded again, run `rivet state reset -c \
         <config> --export {export_name}` before the next run"
    )
}

/// Whether the incremental cursor may advance: only a successful run whose manifest landed (its `_SUCCESS` may be missing) and whose `--validate` did not fail.
pub(super) fn cursor_may_advance(summary: &RunSummary, delivery: &Delivery) -> bool {
    let validated = seeded!(
        "failed-validation-advances-cursor",
        true,
        validate_run_gate(summary).is_ok()
    );
    let delivered = seeded!(
        "unmarked-delivery-holds-cursor",
        delivery.delivered() && delivery.marker_missing().is_none(),
        delivery.delivered()
    );
    summary.status == "success" && delivered && validated
}

/// Advance the incremental cursor of a run [`cursor_may_advance`] admits; the stop a failed store raises, else Ok.
pub(super) fn settle_incremental_cursor(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &RunSummary,
    delivery: &Delivery,
    kind: &str,
) -> crate::error::Result<()> {
    if !cursor_may_advance(summary, delivery) {
        if summary.cursor_high.is_some() {
            log::error!(target: "rivet_pipeline::pipeline::job",
                "{kind} '{}': incremental cursor NOT advanced — the run failed, has no manifest or \
                 did not pass `--validate`, so the next run re-exports this window rather than skip \
                 past it",
                summary.export_name,
            );
        }
        return Ok(());
    }
    let Err(e) = commit_incremental_cursor(state, plan, summary) else {
        return Ok(());
    };
    let stop = cursor_not_stored(
        kind,
        &summary.export_name,
        summary.cursor_high.as_deref(),
        &e,
    );
    if seeded!("unstored-cursor-exits-zero", false, true) {
        return Err(stop);
    }
    log::error!(target: "rivet_pipeline::pipeline::job", "{stop:#}");
    Ok(())
}

/// Store the schema baselines a run held, only when it ended Ok as a success or a skip, or delivered with its `_SUCCESS` missing.
pub(super) fn commit_baselines_of_a_clean_run(
    state: &StateStore,
    summary: &mut RunSummary,
    result: &crate::error::Result<()>,
) {
    let clean = result.is_ok() && matches!(summary.status.as_str(), "success" | "skipped");
    if clean
        || result
            .as_ref()
            .is_err_and(manifest_writer::is_unmarked_stop)
    {
        summary.pending_baselines.commit(state);
    }
}

/// Release or keep the keyset resume anchor of the run that just ended; returns the warning to log, refused when the anchor to release stays.
fn finalize_keyset_anchor(
    state: &StateStore,
    progress: &ProgressClaim<'_>,
    plan: &ResolvedRunPlan,
    run_id: &str,
    o: &RunOutcome<'_>,
) -> crate::error::Result<Option<String>> {
    if !matches!(plan.strategy, ExtractionStrategy::Keyset(_)) {
        return Ok(None);
    }
    let ran_ahead = refused_by_a_gate(o) && cursor_ran_ahead(progress, plan, run_id);
    if !keyset_anchor_survives(o, ran_ahead) || !anchor_holds_a_part(state, progress) {
        let (export, source) = (&plan.export_name, plan.source.state_key());
        state
            .cursors()
            .clear_resume_run_id(export, &source)
            .and_then(|()| state.keyset_ranges().clear_keyset_ranges(export, &source))
            .map_err(|e| e.context(anchor_left_behind(export, run_id)))
            .or_else(|e| seeded!("unreleased-anchor-goes-unsaid", Ok(()), Err(e)))?;
    }
    Ok(ran_ahead.then(|| ran_ahead_warning(&plan.export_name, run_id)))
}

/// Run [`finalize_keyset_anchor`] and log its answer; a refusal goes on as a gate of the run.
pub(super) fn settle_anchor(
    state: &StateStore,
    progress: &ProgressClaim<'_>,
    plan: &ResolvedRunPlan,
    run_id: &str,
    o: &RunOutcome<'_>,
) -> crate::error::Result<()> {
    match finalize_keyset_anchor(state, progress, plan, run_id, o) {
        Ok(warning) => {
            if let Some(w) = warning {
                log::warn!(target: "rivet_pipeline::pipeline::job", "{w}");
            }
            Ok(())
        }
        Err(e) => {
            log::error!(target: "rivet_pipeline::pipeline::job", "{e:#}");
            Err(e)
        }
    }
}

/// What a run says when the state did not let it clear its resume anchor.
fn anchor_left_behind(export_name: &str, run_id: &str) -> String {
    format!(
        "export '{export_name}': run {run_id} ended, but the state database did not let rivet \
         clear its resume point; repair the state database and run again"
    )
}

/// Whether the stored keyset anchor names a run that recorded a part.
fn anchor_holds_a_part(state: &StateStore, progress: &ProgressClaim<'_>) -> bool {
    match progress.resume_run_id() {
        Ok(Some(anchor)) => seeded!(
            "keyset-anchor-kept-without-a-part",
            state.parts().list_files_for_run(&anchor).is_ok(),
            !state
                .parts()
                .list_files_for_run(&anchor)
                .is_ok_and(|parts| parts.is_empty())
        ),
        Ok(None) => false,
        Err(_) => true,
    }
}

/// Whether this run of `plan` continues from a cursor `state` holds; false where the state cannot be read.
pub(super) fn reads_past_a_cursor(state: &StateStore, plan: &ResolvedRunPlan) -> bool {
    plan.strategy.continues_stored_cursor()
        && state
            .cursors()
            .get(&plan.export_name, &plan.source.state_key())
            .is_ok_and(|stored| stored.last_cursor_value.is_some())
}

/// Refuse a run that read no row because its source holds none at or past the stored cursor; the run leaves nothing to resume.
pub(super) fn refuse_an_empty_read_of_a_refilled_source(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    progress: &ProgressClaim<'_>,
    summary: &mut RunSummary,
    meta: &mut MetaConn<'_>,
) -> Result<()> {
    let read_nothing = summary.total_rows == 0 && summary.manifest_parts.is_empty();
    if !read_nothing || !plan.strategy.continues_stored_cursor() {
        return Ok(());
    }
    let stored = progress.cursor()?;
    if stored.last_cursor_value.is_none() {
        return Ok(());
    }
    let held = meta.get().map(|src| refilled::behind(src, plan, &stored));
    let behind = match held {
        Some(Ok(answer)) => answer,
        _ => refilled::behind(meta.reopen()?, plan, &stored)?,
    };
    let refused = refilled::refuse_when_behind(plan, behind);
    if refused.is_err() {
        summary.cursor_high = None;
        state.progress().forget_run_shape(&summary.run_id)?;
    }
    refused
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job;
    use crate::pipeline::job::progress::{
        RunOutcome, cursor_may_advance, cursor_not_stored, cursor_ran_ahead,
        finalize_keyset_anchor, keyset_anchor_survives, refused_by_a_gate, settle_anchor,
    };
    use crate::pipeline::job::test_support::{
        anchor_in, anchored_state, chunked_plan_with_quality, claimed, keyset_plan, not_delivered,
        outcome, refused,
    };
    use crate::pipeline::manifest_writer::Delivery;
    use crate::pipeline::summary::RunSummary;
    use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
    use crate::state::{ProgressClaim, StateStore};

    /// The keyset resume anchor must outlive a run that did not finish.
    #[test]
    fn a_failed_run_holds_the_incremental_cursor_even_when_its_manifest_landed() {
        let gap = not_delivered();
        let landed = Delivery::nothing_owed();
        let run = |status: &str, validated: Option<bool>| {
            let mut summary = RunSummary::stub_for_testing("run-1", "orders");
            summary.status = status.into();
            summary.validated = validated;
            summary
        };
        assert!(cursor_may_advance(&run("success", None), &landed));
        assert!(cursor_may_advance(&run("success", Some(true)), &landed));
        assert!(
            !cursor_may_advance(&run("success", Some(false)), &landed),
            "a run that failed `--validate` exits non-zero: the next run must read its rows again"
        );
        assert!(!cursor_may_advance(&run("failed", None), &landed));
        assert!(!cursor_may_advance(&run("success", None), &gap));
        assert!(!cursor_may_advance(&run("failed", None), &gap));
    }

    #[test]
    fn a_run_whose_manifest_did_not_land_keeps_its_keyset_resume_anchor() {
        let gap = not_delivered();
        let landed = Delivery::nothing_owed();

        assert!(
            keyset_anchor_survives(&outcome(false, &gap), false),
            "parts are durable and nothing names them — the anchor is the only way back to them"
        );
        assert!(
            keyset_anchor_survives(&outcome(true, &landed), false),
            "an export failure keeps its anchor, as it always did"
        );
        assert!(
            keyset_anchor_survives(&outcome(true, &gap), false),
            "both at once is still a run that did not finish"
        );
        assert!(
            !keyset_anchor_survives(&outcome(false, &landed), false),
            "a genuinely complete run MUST clear it, or the next run is misread as a resume of \
             this finished one and reuses its frozen run_id"
        );
        assert!(
            !keyset_anchor_survives(&outcome(false, &landed), true),
            "a finished run's cursor sits on its own last page: that is not a refusal"
        );
    }

    /// A refusal must not become the evidence that lifts it.
    #[test]
    fn a_refused_run_releases_its_keyset_anchor_so_the_next_run_is_graded_again() {
        let gap = not_delivered();
        for delivery in [&Delivery::nothing_owed(), &gap] {
            assert!(
                !keyset_anchor_survives(&refused(delivery), false),
                "a refused run's pages are never adopted, with or without its Failed manifest"
            );
            assert!(
                keyset_anchor_survives(&refused(delivery), true),
                "a cursor that ran ahead would skip the refused pages on a re-read"
            );
        }
        assert!(refused_by_a_gate(&refused(&Delivery::nothing_owed())));
        assert!(
            !refused_by_a_gate(&outcome(true, &Delivery::nothing_owed())),
            "a run that broke off mid-data is resumed, not re-read"
        );
        assert!(
            !refused_by_a_gate(&outcome(false, &Delivery::nothing_owed())),
            "a run that passed its gates was not refused"
        );
    }

    #[test]
    fn a_plan_without_its_checkpoint_is_refused_beside_the_run_its_checkpointed_twin_left() {
        let checkpointed = keyset_plan(false);
        let mut plain = keyset_plan(false);
        if let ExtractionStrategy::Keyset(k) = &mut plain.strategy {
            k.checkpoint = false;
        }
        let st = anchored_state(&checkpointed);
        let refused = st
            .progress()
            .claim(plain.progress_key())
            .err()
            .expect("refused");
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH"),
            "{refused:#}"
        );
        assert!(st.progress().claim(checkpointed.progress_key()).is_ok());
    }

    /// [`finalize_keyset_anchor`] over a state that takes every write.
    fn settled_anchor(
        state: &StateStore,
        progress: &ProgressClaim<'_>,
        plan: &ResolvedRunPlan,
        run_id: &str,
        o: &RunOutcome<'_>,
    ) -> Option<String> {
        finalize_keyset_anchor(state, progress, plan, run_id, o).unwrap()
    }

    #[test]
    fn a_run_whose_anchor_the_state_does_not_release_is_refused_with_the_remedy() {
        let plan = keyset_plan(true);
        for (table, event) in [("export_state", "UPDATE"), ("keyset_range", "DELETE")] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("state.db");
            let st = anchor_in(StateStore::open_at_path(&db).unwrap(), &plan);
            rusqlite::Connection::open(&db)
                .unwrap()
                .execute_batch(&format!(
                    "CREATE TRIGGER kept BEFORE {event} ON {table} \
                     BEGIN SELECT RAISE(ABORT, 'injected on {table}'); END;"
                ))
                .unwrap();
            for ended in [
                refused(&Delivery::nothing_owed()),
                outcome(false, &Delivery::nothing_owed()),
            ] {
                let progress = claimed(&st, &plan);
                let said = settle_anchor(&st, &progress, &plan, "r1", &ended)
                    .expect_err("the anchor is still there");
                let said = format!("{said:#}");
                assert!(said.contains(&format!("injected on {table}")), "{said}");
                assert!(
                    said.contains("repair the state database and run again"),
                    "{said}"
                );
            }
        }
    }

    /// `(anchor, has ranges)` left for `orders`.
    fn anchor_left(st: &StateStore, plan: &ResolvedRunPlan) -> (Option<String>, bool) {
        (
            st.cursors()
                .get_resume_run_id("orders", &plan.source.state_key())
                .unwrap(),
            st.keyset_ranges()
                .has_keyset_ranges("orders", "r1", None)
                .unwrap(),
        )
    }

    #[test]
    fn a_refused_or_finished_run_releases_anchor_and_ranges_and_a_broken_off_one_keeps_both() {
        let plan = keyset_plan(true);
        let kept = (Some("r1".to_string()), true);

        let st = anchored_state(&plan);
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(anchor_left(&st, &plan), kept, "broke off: resumed next run");

        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &refused(&Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(anchor_left(&st, &plan), (None, false), "refused: released");

        let st = anchored_state(&plan);
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(false, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(anchor_left(&st, &plan), (None, false), "finished: released");

        let st = anchored_state(&plan);
        let chunked = chunked_plan_with_quality(None);
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &chunked,
                "r1",
                &refused(&Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(
            anchor_left(&st, &plan),
            kept,
            "not a keyset export: not its anchor"
        );
    }

    #[test]
    fn a_run_that_broke_off_before_its_first_part_releases_its_anchor() {
        let plan = keyset_plan(true);
        let st = StateStore::open_in_memory().unwrap();
        let key = plan.progress_key();
        st.cursors().set_resume_run_id(&key, "r1").unwrap();
        st.keyset_ranges()
            .persist_keyset_ranges("orders", &key.source, "r1", "id", &[(None, None)])
            .unwrap();
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(
            anchor_left(&st, &plan),
            (None, false),
            "no part: nothing to resume"
        );

        st.cursors().set_resume_run_id(&key, "r1").unwrap();
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r2",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(
            anchor_left(&st, &plan),
            (None, false),
            "stopped before adopting an anchor with no part: nothing to resume"
        );
    }

    #[test]
    fn a_run_stopped_before_adopting_an_anchor_with_parts_keeps_it() {
        let plan = keyset_plan(true);
        let st = anchored_state(&plan);
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r2",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(
            anchor_left(&st, &plan),
            (Some("r1".to_string()), true),
            "r1's committed parts are still to be resumed"
        );
    }

    #[test]
    fn a_refused_run_whose_cursor_ran_ahead_keeps_its_anchor_and_says_so() {
        let plan = keyset_plan(true);
        let kept = (Some("r1".to_string()), true);
        let st = anchored_state(&plan);
        st.cursors()
            .update_with_column(&plan.progress_key(), "3")
            .unwrap();

        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &refused(&Delivery::nothing_owed())
            )
            .as_deref(),
            Some(
                "export 'orders': refused run r1 cannot be read again — the stored cursor already \
                 sits past pages it committed (a run interrupted under rivet 0.31 or earlier, or \
                 one stopped right after its cursor moved), so the next run adopts those pages \
                 without grading them. To have every row read and graded again, run `rivet state \
                 reset -c <config> --export orders` before the next run"
            )
        );
        assert_eq!(anchor_left(&st, &plan), kept);

        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None,
            "a run that broke off is resumed whatever its cursor: nothing to warn about"
        );
        assert_eq!(anchor_left(&st, &plan), kept);

        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(false, &Delivery::nothing_owed())
            ),
            None,
            "a finished run's cursor is on its own last page by design"
        );
        assert_eq!(anchor_left(&st, &plan), (None, false));
    }

    #[test]
    fn only_an_incremental_cursor_on_the_runs_own_page_ran_ahead() {
        let (inc, full) = (keyset_plan(true), keyset_plan(false));
        let st = anchored_state(&inc);
        let key = inc.progress_key();
        let claim = st.progress().claim(key.clone()).unwrap();
        assert!(
            !cursor_ran_ahead(&claim, &inc, "r1"),
            "no cursor stored yet"
        );

        st.cursors().update_with_column(&key, "3").unwrap();
        assert!(
            cursor_ran_ahead(&claim, &inc, "r1"),
            "the cursor is r1's page"
        );
        assert!(
            !cursor_ran_ahead(&claim, &inc, "r2"),
            "another run's page: this run began there"
        );
        assert!(
            !cursor_ran_ahead(&claim, &full, "r1"),
            "a full pass releases its anchor itself and re-reads from the start"
        );
        assert!(
            !cursor_ran_ahead(&claim, &chunked_plan_with_quality(None), "r1"),
            "not a keyset export"
        );

        st.cursors().update_with_column(&key, "0").unwrap();
        assert!(
            !cursor_ran_ahead(&claim, &inc, "r1"),
            "the cursor is still where r1 began"
        );
    }

    /// The schema baseline a run held reaches the state only when the run ended Ok as a success or a skip.
    #[test]
    fn a_held_baseline_is_stored_only_by_a_run_that_ended_clean() {
        use crate::pipeline::job::progress::commit_baselines_of_a_clean_run;
        let held = vec![crate::state::SchemaColumn {
            name: "id".into(),
            data_type: "Int64".into(),
            fill: None,
            mark: None,
        }];
        let outcome = |status: &str, ok: bool| {
            let st = crate::state::StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::stub_for_testing("run-1", "orders");
            summary.status = status.into();
            summary.pending_baselines.set("orders", held.clone());
            let result: crate::error::Result<()> = if ok {
                Ok(())
            } else {
                Err(test_anyhow!("refused"))
            };
            commit_baselines_of_a_clean_run(&st, &mut summary, &result);
            st.schemas().get_stored_schema("orders").unwrap()
        };
        assert_eq!(outcome("success", true), Some(held.clone()));
        assert_eq!(outcome("skipped", true), Some(held.clone()));
        assert_eq!(outcome("success", false), None, "a refused final result");
        assert_eq!(outcome("failed", true), None, "a failed status");
        assert_eq!(outcome("interrupted", true), None);
    }

    /// An incremental plan on `updated_at` over the shape the job tests share.
    fn cursor_plan() -> ResolvedRunPlan {
        use crate::plan::{ExtractionStrategy, IncrementalCursorPlan};
        let mut plan = chunked_plan_with_quality(None);
        plan.strategy = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "updated_at".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        plan
    }

    /// A run reads past a cursor only when its mode continues one and the state holds it.
    #[test]
    fn a_run_reads_past_a_cursor_only_when_the_state_holds_one_for_its_mode() {
        let st = StateStore::open_in_memory().unwrap();
        let plan = cursor_plan();
        assert!(
            !job::progress::reads_past_a_cursor(&st, &plan),
            "the first run"
        );
        st.cursors()
            .update_with_column(&plan.progress_key(), "2026-05-30T12:00:00Z")
            .unwrap();
        assert!(job::progress::reads_past_a_cursor(&st, &plan));
        let mut full = plan;
        full.strategy = crate::plan::ExtractionStrategy::Snapshot;
        assert!(
            !job::progress::reads_past_a_cursor(&st, &full),
            "a full run reads all"
        );
    }

    /// The incremental cursor moves only for a successful run whose manifest landed, and a failed store stops the run.
    #[test]
    fn settle_incremental_cursor_advances_only_a_run_that_succeeded_with_its_manifest() {
        use crate::pipeline::job::progress::settle_incremental_cursor;
        let stored = |status: &str, gap: Option<&str>| {
            let st = crate::state::StateStore::open_in_memory().unwrap();
            let plan = cursor_plan();
            let mut summary = RunSummary::stub_for_testing("run-1", "orders");
            summary.status = status.into();
            summary.cursor_high = Some("2026-05-30T12:00:00Z".into());
            let delivery = match gap {
                Some(why) => Delivery::NotDelivered { why: why.into() },
                None => Delivery::nothing_owed(),
            };
            settle_incremental_cursor(&st, &plan, &summary, &delivery, "export").unwrap();
            st.cursors()
                .get("orders", &plan.source.state_key())
                .unwrap()
                .last_cursor_value
        };
        assert_eq!(
            stored("success", None).as_deref(),
            Some("2026-05-30T12:00:00Z")
        );
        assert_eq!(stored("failed", None), None, "a failed status");
        assert_eq!(stored("success", Some("gap")), None, "a manifest gap");
    }

    #[test]
    fn settle_incremental_cursor_raises_the_stop_of_a_cursor_that_could_not_be_stored() {
        use crate::pipeline::job::progress::settle_incremental_cursor;
        let st = crate::state::StateStore::open_in_memory().unwrap();
        let plan = chunked_plan_with_quality(None);
        let mut summary = RunSummary::stub_for_testing("run-1", "orders");
        summary.status = "success".into();
        summary.cursor_high = Some("7".into());
        let stop =
            settle_incremental_cursor(&st, &plan, &summary, &Delivery::nothing_owed(), "export")
                .expect_err("a cursor without an identity cannot be stored");
        assert_eq!(
            crate::error::error_code(&stop),
            Some("RIVET_STATE_CURSOR_NOT_STORED"),
            "{stop:#}"
        );
    }

    #[test]
    fn a_cursor_that_was_not_stored_is_a_coded_failure_naming_its_cause() {
        let cause = test_anyhow!("attempt to write a readonly database");
        let err = cursor_not_stored("export", "orders", Some("7"), &cause);
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_CURSOR_NOT_STORED")
        );
        assert_eq!(crate::error::classify_exit(&err), 1);
        assert_eq!(
            err.to_string(),
            "export 'orders': the rows are delivered and the manifest is written, but the \
             incremental cursor could not be stored (attempt to write a readonly database), so \
             the next run delivers the same rows again. Repair the state database before the \
             next run."
        );
        let nul = cursor_not_stored("export", "orders", Some("a\0b"), &cause).to_string();
        assert!(
            nul.ends_with(
                "again. The cursor value holds a NUL character, which a PostgreSQL state database \
                 cannot store: use a cursor column without it, or keep the state in SQLite."
            ),
            "{nul}"
        );
    }

    #[test]
    fn a_finished_keyset_run_releases_its_anchor_and_the_ranges_of_its_own_source_only() {
        use crate::plan::{ExtractionStrategy, KeysetPlan};
        let chunked = chunked_plan_with_quality(None);
        let mut plan = chunked.clone();
        plan.strategy = ExtractionStrategy::Keyset(KeysetPlan {
            key_column: "id".into(),
            chunk_size: 10,
            checkpoint: true,
            incremental: false,
            parallel: 2,
            key_rest: Vec::new(),
        });
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let (key, name) = (plan.progress_key(), plan.export_name.as_str());
        let one = [(None, None)];
        state.cursors().set_resume_run_id(&key, "run_1").unwrap();
        state
            .keyset_ranges()
            .persist_keyset_ranges(name, &key.source, "run_1", "id", &one)
            .unwrap();
        state
            .keyset_ranges()
            .persist_keyset_ranges(name, "another/source", "run_2", "id", &one)
            .unwrap();
        state
            .parts()
            .record_file(crate::state::FilePart {
                run_id: "run_1",
                export_name: name,
                file_name: "p0",
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                cursor_high: Some("1"),
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        let anchored = || {
            state
                .cursors()
                .get_resume_run_id(name, &key.source)
                .unwrap()
        };

        let claim = state.progress().claim(key.clone()).unwrap();
        let landed = Delivery::nothing_owed();
        let ended = |failed| job::progress::RunOutcome {
            failed,
            data_complete: !failed,
            delivery: &landed,
        };

        job::progress::finalize_keyset_anchor(&state, &claim, &plan, "run_1", &ended(true))
            .unwrap();
        assert_eq!(
            anchored().as_deref(),
            Some("run_1"),
            "a run that broke off keeps it"
        );
        job::progress::finalize_keyset_anchor(&state, &claim, &chunked, "run_1", &ended(false))
            .unwrap();
        assert_eq!(anchored().as_deref(), Some("run_1"), "not a keyset finish");
        job::progress::finalize_keyset_anchor(&state, &claim, &plan, "run_1", &ended(false))
            .unwrap();
        assert_eq!(anchored(), None);
        assert!(
            !state
                .keyset_ranges()
                .has_keyset_ranges(name, "run_1", None)
                .unwrap()
        );
        assert!(
            state
                .keyset_ranges()
                .has_keyset_ranges(name, "run_2", None)
                .unwrap(),
            "another source keeps its ranges"
        );
    }
}
