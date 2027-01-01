//! The stored anchor of a keyset run: whether this run may resume it, takes it up or releases it.

use crate::error::Result;
use crate::pipeline::RunSummary;
use crate::pipeline::job::over::delivered;
use crate::pipeline::keyset::pages::{keyset_plan, rehydrate_keyset_pages_probed};
use crate::pipeline::keyset::ranges::{ranges_cover_the_span, ranges_with_parts};
use crate::plan::{KeysetPlan, ResolvedRunPlan};
use crate::state::StateStore;

/// Whether a keyset run that starts after `after` reads the table from its first key.
pub(crate) fn reads_from_first_key(incremental: bool, after: Option<&str>) -> bool {
    !incremental || after.is_none()
}

/// Whether a crash anchor was written by this runner shape: only a parallel run persists ranges for it.
fn anchor_is_own(parallel_runner: bool, anchor_has_ranges: bool) -> bool {
    parallel_runner == anchor_has_ranges
}

/// Refuse to read in parallel over the interrupted run `rid` of a sequential `keyset_incremental` export, whose cursor moved past pages no manifest names.
fn refuse_a_sequential_anchor(st: &StateStore, export_name: &str, rid: &str) -> Result<()> {
    if st
        .keyset_ranges()
        .has_keyset_ranges(export_name, rid, None)?
    {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED,
        "export '{export_name}': interrupted run {rid} read one page after another and continues past \
             the last key (`keyset_incremental`, or `source.mongo.resume`), and its cursor already \
             moved past pages no manifest names — a parallel run would seek past them and lose them. \
             Re-run once with `parallel: 1` to finish run {rid}, then raise `parallel:`."
    )
}

/// The refusal a run of `plan` meets over the interrupted keyset run its progress is anchored on, with nothing cleared.
pub(crate) fn refuse_unresumable_anchor(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<()> {
    let kp = keyset_plan(plan)?;
    let parallel = matches!(
        crate::pipeline::unit_driver::runner_of(plan),
        crate::pipeline::BatchRunner::KeysetParallel
    );
    if !kp.checkpoint || !kp.incremental || !parallel {
        return Ok(());
    }
    match progress.resume_run_id()? {
        Some(rid) if delivered(state, plan, &plan.export_name, &rid)?.is_some() => Ok(()),
        Some(rid) => refuse_a_sequential_anchor(state, &plan.export_name, &rid),
        None => Ok(()),
    }
}

/// The crash anchor to resume, or `None` when another runner shape wrote it or its stored ranges no longer cover the key span: the parts of that run go by `remove_parts`, because this run reads their rows again, then the anchor is cleared.
pub(super) fn resume_anchor(
    state: Option<&StateStore>,
    (export_name, scope): (&str, &str),
    rid: Option<String>,
    parallel_runner: bool,
    key: &str,
    (incremental, floor): (bool, Option<&str>),
    remove_parts: &dyn Fn(&StateStore, &str) -> Result<()>,
) -> Result<Option<String>> {
    let (Some(rid), Some(st)) = (rid.clone(), state) else {
        return Ok(rid);
    };
    let on_key = parallel_runner.then_some(key);
    let anchor_has_ranges = st
        .keyset_ranges()
        .has_keyset_ranges(export_name, &rid, on_key)?;
    let own = anchor_is_own(parallel_runner, anchor_has_ranges);
    let whole = !parallel_runner || {
        let ranges = st
            .keyset_ranges()
            .load_keyset_ranges(export_name, &rid, key)?;
        let cursor_moved =
            incremental && floor.is_some() && ranges.last().and_then(|r| r.hi.as_deref()) == floor;
        cursor_moved
            || seeded!(
                "resumed-keyset-trusts-its-stored-ranges",
                true,
                ranges_cover_the_span(&ranges, &ranges_with_parts(st, &rid)?, incremental, floor)
            )
    };
    if own && whole {
        return Ok(Some(rid));
    }
    if parallel_runner && incremental {
        refuse_a_sequential_anchor(st, export_name, &rid)?;
    }
    let why = if own {
        "has stored key ranges that do not cover the whole table (the state was edited or damaged)"
    } else if parallel_runner {
        "left no parallel ranges on this key (a sequential run, or one keyed differently)"
    } else {
        "was a parallel keyset run, which a sequential one cannot continue"
    };
    log::warn!(
        target: "rivet_pipeline::pipeline::keyset", "export '{export_name}': interrupted run {rid} {why} — starting a fresh pass, which \
         removes the parts of that run no manifest names"
    );
    remove_parts(st, &rid)?;
    st.cursors().clear_resume_run_id(export_name, scope)?;
    Ok(None)
}

/// Every key the interrupted run `rid` stored as the end of a page or range, one value per key column.
fn stored_keys(st: &StateStore, kp: &KeysetPlan, export: &str, rid: &str) -> Result<Vec<String>> {
    let pages = st.parts().committed_cursor_highs(rid)?;
    let ranges = st
        .keyset_ranges()
        .load_keyset_ranges(export, rid, &kp.cursor_identity())?;
    let bounds = ranges.into_iter().flat_map(|r| [r.lo, r.hi, r.max_key]);
    Ok(pages
        .into_iter()
        .chain(bounds.flatten())
        .flat_map(|key| serde_json::from_str::<Vec<String>>(&key).unwrap_or_else(|_| vec![key]))
        .collect())
}

/// The interrupted run `rid`, or `None` when an older rivet read it by seeks that could miss or repeat rows of its keys: its parts go and the export starts again. A `keyset_incremental` run goes on, because its one unique key was never skipped.
pub(super) fn without_a_misread_run(
    state: Option<&StateStore>,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    rid: Option<String>,
) -> Result<Option<String>> {
    let (Some(run), Some(st), Ok(engine)) = (&rid, state, plan.sql_engine()) else {
        return Ok(rid);
    };
    let export = &plan.export_name;
    if kp.incremental
        || seeded!(
            "resume-trusts-pages-of-an-older-seek",
            true,
            st.progress().seeks_in_the_key_type(run)?
        )
        || !stored_keys(st, kp, export, run)?
            .iter()
            .any(|key| engine.was_sought_off_its_value(key))
    {
        return Ok(rid);
    }
    log::warn!(
        target: "rivet_pipeline::pipeline::keyset", "export '{export}': interrupted run {run} was started by an older \
         rivet, which could skip or repeat rows at a page that ends on a `datetime` key — starting a \
         fresh pass, which removes the parts of that run no manifest names"
    );
    crate::pipeline::dead_parts::remove_abandoned_parts(st, plan, run)?;
    st.cursors()
        .clear_resume_run_id(export, &plan.source.state_key())?;
    Ok(None)
}

/// Does a sequential keyset run seek from the persisted cursor (crash recovery, or `keyset_incremental`) rather than from the start of the key space?
pub(super) fn seeks_from_persisted_cursor(
    checkpoint: bool,
    recovering_crash: bool,
    incremental: bool,
) -> bool {
    checkpoint && (recovering_crash || incremental)
}

/// Is the resume anchor released as soon as the data is complete?
fn releases_anchor_at_data_complete(checkpoint: bool, incremental: bool) -> bool {
    checkpoint && !incremental
}

/// The interrupted sequential run to go on with, when the export keeps checkpoints.
pub(super) fn sequential_anchor(
    state: Option<&StateStore>,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<Option<String>> {
    if !kp.checkpoint || state.is_none() {
        return Ok(None);
    }
    resume_anchor(
        state,
        (&plan.export_name, &plan.source.state_key()),
        without_a_misread_run(state, plan, kp, progress.resume_run_id()?)?,
        false,
        &kp.key_column,
        (kp.incremental, None),
        &|st, run_id| crate::pipeline::dead_parts::remove_abandoned_parts(st, plan, run_id),
    )
}

/// Go on with the interrupted run `rid`, or anchor a fresh one; the last key the interrupted run committed.
pub(super) fn take_up(
    st: &StateStore,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    summary: &mut RunSummary,
    progress: &crate::state::ProgressClaim<'_>,
    rid: Option<String>,
) -> Result<Option<String>> {
    let Some(rid) = rid else {
        if !kp.incremental {
            st.cursors()
                .clear_cursor_value(&plan.export_name, &plan.source.state_key())?;
        }
        st.cursors()
            .set_resume_run_id(progress.key(), &summary.run_id)?;
        return Ok(None);
    };
    summary.run_id.clone_from(&rid);
    let forgotten = st.parts().forget_unfinished_page_parts(&rid)?;
    log::debug!(target: "rivet_pipeline::pipeline::keyset", "keyset resume: {forgotten} part(s) of an unfinished page re-read");
    rehydrate_keyset_pages_probed(st, &rid, plan, summary)?;
    let high = st.parts().last_committed_cursor_high(&rid)?;
    if high.is_some() {
        summary.cursor_low.clone_from(&high);
    }
    Ok(high)
}

/// Forget the resume anchor of a run that has read every page, where that is the moment to.
pub(super) fn release_anchor(
    state: Option<&StateStore>,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
) -> Result<()> {
    let Some(st) = state else { return Ok(()) };
    if releases_anchor_at_data_complete(kp.checkpoint, kp.incremental) {
        st.cursors()
            .clear_resume_run_id(&plan.export_name, &plan.source.state_key())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::pipeline::keyset::anchor::{
        anchor_is_own, releases_anchor_at_data_complete, resume_anchor,
        seeks_from_persisted_cursor, sequential_anchor, without_a_misread_run,
    };
    use crate::plan::KeysetPlan;
    use crate::state::RunShape;
    use crate::state::StateStore;

    fn anchor_key() -> crate::state::ProgressKey {
        crate::state::ProgressKey {
            export_name: "e".into(),
            source: "p".into(),
            superseded_source: None,
            stream: String::new(),
            schema: String::new(),
            population: String::new(),
            column: Some("id".into()),
            landing: Default::default(),
            mode: "keyset",
            continues_high_water: false,
            resumable: true,
            shape: Default::default(),
        }
    }

    /// [`resume_anchor`] of run `rid`, whose parts are removed while its anchor still names it.
    fn anchor_for(
        st: &StateStore,
        rid: &str,
        parallel: bool,
        incremental: bool,
    ) -> Result<Option<String>> {
        let removed = std::cell::RefCell::new(Vec::new());
        let remove = |st: &StateStore, run: &str| {
            assert_eq!(
                st.cursors().get_resume_run_id("e", "p").unwrap().as_deref(),
                Some(run)
            );
            removed.borrow_mut().push(run.to_string());
            Ok(())
        };
        let kept = resume_anchor(
            Some(st),
            ("e", "p"),
            Some(rid.into()),
            parallel,
            "id",
            (incremental, None),
            &remove,
        )?;
        let dropped = Vec::from_iter(kept.is_none().then(|| rid.to_string()));
        assert_eq!(
            removed.into_inner(),
            dropped,
            "only a dropped run loses its parts"
        );
        Ok(kept)
    }

    #[test]
    fn a_parallel_incremental_run_refuses_a_sequential_anchor_whose_cursor_ran_ahead() {
        let st = StateStore::open_in_memory().unwrap();
        st.cursors()
            .set_resume_run_id(&anchor_key(), "seq")
            .unwrap();
        let err = anchor_for(&st, "seq", true, true).unwrap_err();
        assert!(
            err.to_string()
                .contains("Re-run once with `parallel: 1` to finish run seq"),
            "{err}"
        );
        assert_eq!(
            st.cursors().get_resume_run_id("e", "p").unwrap(),
            Some("seq".into()),
            "the anchor keeps the crashed run's pages reachable"
        );
    }

    /// A run an older rivet left at an instant of a SQL Server key is dropped; one this rivet opened, one of another key or engine, and a `keyset_incremental` one go on.
    #[test]
    fn only_an_older_run_over_a_sql_server_instant_starts_again() {
        use crate::config::SourceType::{Mssql, Postgres};
        let tick = r#"["2026-01-01T00:00:01.003333","7"]"#;
        let shape = || RunShape::new([("format".to_string(), "p".to_string())].into());
        for (case, source, last, opened_here, incremental, ranged, goes_on) in [
            ("page", Mssql, tick, false, false, false, false),
            ("range", Mssql, tick, false, false, true, false),
            ("opened here", Mssql, tick, true, false, false, true),
            (
                "integer key",
                Mssql,
                r#"["5","7"]"#,
                false,
                false,
                false,
                true,
            ),
            ("engine", Postgres, tick, false, false, false, true),
            ("incremental", Mssql, tick, false, true, false, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let st = StateStore::open_in_memory().unwrap();
            let mut plan = crate::pipeline::chunked::m8_plan(dir.path());
            plan.source.source_type = source;
            let kp = KeysetPlan {
                key_column: "k".into(),
                chunk_size: 3,
                checkpoint: true,
                incremental,
                parallel: 1,
                key_rest: vec!["id".into()],
            };
            let (export, scope) = (plan.export_name.clone(), plan.source.state_key());
            let mut key = anchor_key();
            (key.export_name, key.source) = (export.clone(), scope.clone());
            if opened_here {
                key.shape = shape();
            }
            st.cursors().set_resume_run_id(&key, "r").unwrap();
            if ranged {
                let ranges = [(None, Some(last.to_string()))];
                st.keyset_ranges()
                    .persist_keyset_ranges(&export, &scope, "r", &kp.cursor_identity(), &ranges)
                    .unwrap();
            } else {
                st.parts()
                    .record_file(crate::state::FilePart {
                        run_id: "r",
                        export_name: &export,
                        file_name: "p.parquet",
                        rows: 3,
                        bytes: 5,
                        format: "parquet",
                        compression: None,
                        cursor_high: Some(last),
                        content_fingerprint: "",
                        content_md5: "",
                    })
                    .unwrap();
            }
            let kept = if ranged {
                without_a_misread_run(Some(&st), &plan, &kp, Some("r".into()))
            } else {
                let progress = st.progress().claim(key).unwrap();
                sequential_anchor(Some(&st), &plan, &kp, &progress)
            };
            let kept = kept.unwrap();
            let anchored = st.cursors().get_resume_run_id(&export, &scope).unwrap();
            let want = goes_on.then(|| "r".to_string());
            assert_eq!((&kept, &anchored), (&want, &want), "{case}");
        }
    }

    #[test]
    fn a_damaged_range_set_starts_a_fresh_pass_and_a_moved_cursor_does_not() {
        let st = StateStore::open_in_memory().unwrap();
        let open = |rid: &str, hi: Option<&str>| {
            let ranges = [
                (Some("1".to_string()), Some("5".to_string())),
                (Some("7".to_string()), hi.map(str::to_string)),
            ];
            st.cursors().set_resume_run_id(&anchor_key(), rid).unwrap();
            st.keyset_ranges()
                .persist_keyset_ranges("e", "p", rid, "id", &ranges)
                .unwrap();
        };
        let resume = |rid: &str, floor| {
            resume_anchor(
                Some(&st),
                ("e", "p"),
                Some(rid.into()),
                true,
                "id",
                (true, floor),
                &|_, _| Ok(()),
            )
            .unwrap()
        };
        open("holed", Some("9"));
        assert_eq!(resume("holed", Some("1")), None);
        assert_eq!(st.cursors().get_resume_run_id("e", "p").unwrap(), None);
        open("finished", Some("9"));
        assert_eq!(resume("finished", Some("9")), Some("finished".into()));
    }

    #[test]
    fn resume_anchor_keeps_its_own_shape_and_clears_the_other() {
        let st = StateStore::open_in_memory().unwrap();
        let ranges = [(None, Some("5".to_string())), (Some("5".to_string()), None)];
        let anchored = |rid: &str, ranged_on: Option<&str>| {
            st.cursors().set_resume_run_id(&anchor_key(), rid).unwrap();
            if let Some(key) = ranged_on {
                st.keyset_ranges()
                    .persist_keyset_ranges("e", "p", rid, key, &ranges)
                    .unwrap();
            }
        };
        anchored("par", Some("id"));
        assert_eq!(
            anchor_for(&st, "par", true, false).unwrap(),
            Some("par".into())
        );
        assert_eq!(
            st.cursors().get_resume_run_id("e", "p").unwrap(),
            Some("par".into()),
            "kept"
        );
        assert_eq!(anchor_for(&st, "par", false, false).unwrap(), None);
        assert_eq!(
            st.cursors().get_resume_run_id("e", "p").unwrap(),
            None,
            "a sequential run clears a parallel anchor"
        );

        anchored("seq", None);
        assert_eq!(
            anchor_for(&st, "seq", false, false).unwrap(),
            Some("seq".into())
        );
        assert_eq!(anchor_for(&st, "seq", true, false).unwrap(), None);
        assert_eq!(
            st.cursors().get_resume_run_id("e", "p").unwrap(),
            None,
            "a parallel run clears a sequential anchor"
        );

        anchored("other", Some("ts"));
        assert_eq!(
            anchor_for(&st, "other", true, false).unwrap(),
            None,
            "ranges on another key do not make a parallel anchor on this one"
        );
        assert_eq!(
            resume_anchor(
                None,
                ("e", "p"),
                Some("x".into()),
                true,
                "id",
                (false, None),
                &|_, _| Ok(())
            )
            .unwrap(),
            Some("x".into())
        );
    }

    #[test]
    fn an_anchor_belongs_to_the_runner_shape_that_wrote_it() {
        assert!(anchor_is_own(true, true), "parallel resumes its own ranges");
        assert!(
            anchor_is_own(false, false),
            "sequential resumes its own pages"
        );
        assert!(
            !anchor_is_own(true, false),
            "parallel never adopts a sequential anchor"
        );
        assert!(
            !anchor_is_own(false, true),
            "sequential never continues a parallel anchor"
        );
    }

    #[test]
    fn keyset_seeks_from_the_cursor_only_for_recovery_or_incremental() {
        assert!(
            seeks_from_persisted_cursor(true, true, false),
            "crash recovery"
        );
        assert!(
            seeks_from_persisted_cursor(true, false, true),
            "keyset_incremental"
        );
        assert!(
            !seeks_from_persisted_cursor(true, false, false),
            "clean re-run: full pass"
        );
        assert!(
            !seeks_from_persisted_cursor(false, true, true),
            "no checkpoint, no cursor"
        );
    }

    #[test]
    fn only_a_crash_recovery_run_releases_its_anchor_at_data_complete() {
        assert!(releases_anchor_at_data_complete(true, false));
        assert!(
            !releases_anchor_at_data_complete(true, true),
            "incremental keeps it to finalize"
        );
        assert!(
            !releases_anchor_at_data_complete(false, false),
            "no checkpoint, no anchor"
        );
    }
}
