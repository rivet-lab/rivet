//! Committing a unit, in ONE fixed order (ADR-0017).

use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::thread::Scope;

use crate::error::Result;
use crate::journal::RunEvent;
use crate::pipeline::commit::{
    Observations, PartKind, PartRecord, UnitChecksums, UnitId, record_part,
};
use crate::pipeline::governor::{GovernorHarness, WorkerFinished};
use crate::pipeline::summary::RunSummary;
use crate::pipeline::unit_columns::UnitColumns;
use crate::plan::ResolvedRunPlan;
use crate::state::StateStore;

/// Collects a parallel runner's worker output; [`FanIn::finish`] drains it.
#[derive(Default)]
pub(crate) struct FanIn {
    parts: Mutex<Vec<(UnitId, PartRecord)>>,
    debris: Mutex<Vec<(UnitId, PartRecord)>>,
    observed: Mutex<Observations>,
    /// The columns told to the state: a page is observed before its unit is kept.
    kept: Mutex<UnitColumns>,
    committed: Mutex<Vec<(UnitId, UnitChecksums)>>,
    errors: Mutex<Vec<(FailedAt, anyhow::Error)>>,
    finished: AtomicUsize,
}

/// What failed in a parallel run: a unit, or a step beside one.
#[derive(Debug)]
enum FailedAt {
    Unit(UnitId),
    Step(String),
}

impl std::fmt::Display for FailedAt {
    /// The label of the failure in the log and in the run's error.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unit(unit) => unit.fmt(f),
            Self::Step(step) => f.write_str(step),
        }
    }
}

fn locked<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn inner<T>(m: Mutex<T>) -> T {
    m.into_inner().unwrap_or_else(|e| e.into_inner())
}

impl FanIn {
    /// The count the governor's exit predicate waits on: bumped once per [`Self::spawn`], panic included.
    pub(crate) fn finished(&self) -> &AtomicUsize {
        &self.finished
    }

    /// A part is durable at the destination: it is recorded even if its unit later fails.
    pub(crate) fn part(&self, unit: UnitId, rec: PartRecord) {
        locked(&self.parts).push((unit, rec));
    }

    /// A part an attempt of `unit` left durable before it failed: recorded, and never journaled as a finished unit.
    pub(crate) fn debris(&self, unit: UnitId, rec: PartRecord) {
        locked(&self.debris).push((unit, rec));
    }

    /// What a worker SAW (ADR-0029): applied on the failure path too.
    pub(crate) fn observe(&self, o: Observations) {
        locked(&self.observed).merge(o);
    }

    /// Keep the columns a unit read for a process that continues `run_id`, one worker at a time and before the unit counts as done.
    pub(crate) fn keep_columns(
        &self,
        columns: &UnitColumns,
        plan: &ResolvedRunPlan,
        run: (&StateStore, &str),
    ) -> Result<()> {
        let mut kept = locked(&self.kept);
        kept.keep_beyond(columns, plan, run)?;
        kept.merge(columns);
        let before = &mut locked(&self.observed).columns.before;
        *before = before.take().or_else(|| kept.before.clone());
        Ok(())
    }

    /// A unit COMMITTED: its checksums enter the ledger under that unit.
    pub(crate) fn contribute(&self, unit: UnitId, c: UnitChecksums) {
        locked(&self.committed).push((unit, c));
    }

    /// `unit` failed: the drain journals it and fails the run, kept typed so its code and class survive.
    pub(crate) fn fail_unit(&self, unit: UnitId, err: anyhow::Error) {
        self.record_failure(FailedAt::Unit(unit), err);
    }

    /// A step beside the units failed, and the run fails with it after the drain.
    pub(crate) fn fail(&self, step: &str, err: anyhow::Error) {
        self.record_failure(FailedAt::Step(step.to_string()), err);
    }

    /// Log a failure and keep it for the drain.
    fn record_failure(&self, at: FailedAt, err: anyhow::Error) {
        log::error!("{at} failed: {err:#}");
        locked(&self.errors).push((at, err));
    }

    /// Record `result`'s error as a step failure instead of dropping it.
    pub(crate) fn fail_on_err<T>(&self, label: &str, result: anyhow::Result<T>) {
        if let Err(e) = result {
            self.fail(label, e);
        }
    }

    /// Run `body` of `unit` on a scoped thread: counted as finished on every exit, an `Err` or a panic recorded as the unit's failure.
    pub(crate) fn spawn<'s>(
        &'s self,
        scope: &'s Scope<'s, '_>,
        unit: UnitId,
        body: impl FnOnce() -> Result<()> + Send + 's,
    ) {
        scope.spawn(move || {
            let _finished = WorkerFinished::new(&self.finished);
            #[expect(
                clippy::disallowed_methods,
                reason = "a lane panic becomes a coded failure at this boundary"
            )]
            let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
            match caught {
                Ok(Ok(())) => {}
                Ok(Err(e)) => self.fail_unit(unit, e),
                Err(payload) => self.fail_unit(
                    unit,
                    crate::error::coded(
                        crate::error::codes::INTERNAL_RUN_INVARIANT,
                        format!("worker panicked: {}", panic_text(&*payload)),
                    ),
                ),
            }
        });
    }

    /// Drain on the parent, in this order: governor log, observations, every durable part (`record_part`, `file_log` per ADR-0017), every committed unit's checksums, then the bail if any unit failed.
    pub(crate) fn finish(
        self,
        plan: &ResolvedRunPlan,
        summary: &mut RunSummary,
        file_log: Option<&StateStore>,
        governor: Option<GovernorHarness>,
        kind: impl Fn(usize, UnitId) -> PartKind,
        on_err: impl FnOnce(&[String]) -> anyhow::Error,
    ) -> Result<()> {
        let errors = self.drain(plan, summary, file_log, governor, kind);
        settle_units(plan, summary, errors, on_err)
    }

    /// [`Self::finish`] up to the bail: every unit's failure, labelled, for the caller to settle.
    pub(crate) fn drain(
        self,
        plan: &ResolvedRunPlan,
        summary: &mut RunSummary,
        file_log: Option<&StateStore>,
        governor: Option<GovernorHarness>,
        kind: impl Fn(usize, UnitId) -> PartKind,
    ) -> Vec<(String, anyhow::Error)> {
        if let Some(g) = governor {
            g.drain_into(summary);
        }
        record_units(
            plan,
            summary,
            file_log,
            inner(self.observed),
            inner(self.parts),
            kind,
            inner(self.committed),
        );
        record_debris(plan, summary, file_log, inner(self.debris));
        inner(self.errors)
            .into_iter()
            .map(|(at, e)| {
                let e = crate::source::code_a_missing_relation(
                    e,
                    &plan.export_name,
                    plan.source_table.as_deref(),
                    Some(&plan.base_query),
                );
                if let FailedAt::Unit(unit) = at {
                    journal_failed_unit(summary, unit, &e);
                }
                (at.to_string(), e)
            })
            .collect()
    }
}

/// The end of a drained fan-in: `Ok` (and validated) without a failure, else every failure in label order.
pub(crate) fn settle_units(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    errors: Vec<(String, anyhow::Error)>,
    on_err: impl FnOnce(&[String]) -> anyhow::Error,
) -> Result<()> {
    if errors.is_empty() {
        mark_validated(plan, summary);
    }
    unit_result(errors, on_err)
}

/// `Ok` without a failure, else every failure in label order through [`unit_failures`].
pub(crate) fn unit_result(
    mut errors: Vec<(String, anyhow::Error)>,
    on_err: impl FnOnce(&[String]) -> anyhow::Error,
) -> Result<()> {
    if errors.is_empty() {
        return Ok(());
    }
    errors.sort_by(|a, b| a.0.cmp(&b.0));
    Err(unit_failures(errors, on_err))
}

/// `on_err` over every unit's `label: cause`.
pub(crate) fn unit_failures(
    errors: Vec<(String, anyhow::Error)>,
    on_err: impl FnOnce(&[String]) -> anyhow::Error,
) -> anyhow::Error {
    let (labels, mut causes): (Vec<String>, Vec<anyhow::Error>) = errors.into_iter().unzip();
    let worst = seeded!(
        "worker-error-loses-its-class",
        None,
        crate::error::worst_typed_failure_idx(&causes)
    );
    let mut lines: Vec<String> = labels
        .iter()
        .zip(&causes)
        .enumerate()
        .filter(|(j, _)| Some(*j) != worst)
        .map(|(_, (label, e))| format!("{label}: {e:#}"))
        .collect();
    let Some(i) = worst else {
        return on_err(&lines);
    };
    lines.push(
        labels
            .get(i)
            .cloned()
            .unwrap_or_else(|| format!("unit {i}")),
    );
    let message = format!("{:#}", on_err(&lines));
    causes.swap_remove(i).context(message)
}

/// Commit one unit inline: observations, every durable part, then.
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_unit(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    file_log: Option<&StateStore>,
    unit: UnitId,
    parts: Vec<PartRecord>,
    kind: impl Fn(usize) -> PartKind,
    observed: Observations,
    outcome: Result<UnitChecksums>,
    checkpoint: impl FnOnce(&RunSummary) -> Result<()>,
) -> Result<()> {
    let empty = parts.is_empty();
    let outcome = match file_log {
        Some(st) => outcome.and_then(|sums| {
            let told = &mut summary.ledger.observed.columns;
            told.keep_beyond(&observed.columns, plan, (st, &summary.run_id))?;
            Ok(sums)
        }),
        None => outcome,
    };
    let parts = parts.into_iter().map(|p| (unit, p));
    let sums = match outcome {
        Ok(sums) => sums,
        Err(e) => {
            summary.ledger.observe(observed);
            record_debris(plan, summary, file_log, parts);
            journal_failed_unit(summary, unit, &e);
            return Err(e);
        }
    };
    record_units(
        plan,
        summary,
        file_log,
        observed,
        parts,
        |i, _| kind(i),
        Some((unit, sums)),
    );
    if !empty {
        mark_validated(plan, summary);
    } else if let UnitId::Chunk(chunk_index) = unit {
        summary.journal.record(RunEvent::ChunkCompleted {
            chunk_index,
            rows: 0,
            file_name: None,
        });
    }
    checkpoint(summary)
}

/// The shared order: observations, every durable part through `record_part`, then committed checksums.
fn record_units(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    file_log: Option<&StateStore>,
    observed: Observations,
    parts: impl IntoIterator<Item = (UnitId, PartRecord)>,
    kind: impl Fn(usize, UnitId) -> PartKind,
    committed: impl IntoIterator<Item = (UnitId, UnitChecksums)>,
) {
    summary.ledger.observe(observed);
    for (i, (unit, rec)) in parts.into_iter().enumerate() {
        record_part(plan, summary, file_log, &rec, kind(i, unit), unit);
    }
    for (unit, c) in committed {
        summary.ledger.contribute(unit, c);
    }
}

/// Record the parts failed units left durable as files of the run that finish no unit.
fn record_debris(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    file_log: Option<&StateStore>,
    debris: impl IntoIterator<Item = (UnitId, PartRecord)>,
) {
    for (part_index, (unit, rec)) in debris.into_iter().enumerate() {
        let kind = PartKind::File { part_index };
        record_part(plan, summary, file_log, &rec, kind, unit);
    }
}

/// Journal that `unit` failed with `err`, counting the times it failed in this run; a run of one unit has its own end to say so.
fn journal_failed_unit(summary: &mut RunSummary, unit: UnitId, err: &anyhow::Error) {
    let chunk_index = match unit {
        UnitId::Run => return,
        UnitId::Chunk(i) | UnitId::Page(i) | UnitId::Range(i) => i,
    };
    if seeded!("failed-unit-not-journaled", true, false) {
        return;
    }
    let failed_before = summary.journal.failures_of_chunk(chunk_index);
    summary.journal.record(RunEvent::ChunkFailed {
        chunk_index,
        error: crate::redact::redact_error(err),
        attempt: failed_before + 1,
    });
}

/// Under `validate`, record the pass once: the verdict and its journal entry.
fn mark_validated(plan: &ResolvedRunPlan, summary: &mut RunSummary) {
    if plan.validate && summary.validated != Some(true) {
        summary.validated = Some(true);
        summary
            .journal
            .record(RunEvent::ValidationResult { passed: true });
    }
}

fn panic_text(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic".into())
}

#[cfg(test)]
mod tests {
    use crate::journal::RunEvent;
    use crate::pipeline::commit::tests::{synthetic_parts, test_summary};
    use crate::pipeline::commit::{Observations, PartKind, UnitChecksums, UnitId};
    use crate::pipeline::fan_in::{FanIn, commit_unit, inner};
    use crate::pipeline::summary::RunSummary;
    use crate::plan::test_support::test_plan;
    use std::sync::atomic::Ordering;

    fn chunk_kind(_: usize, u: UnitId) -> PartKind {
        match u {
            UnitId::Chunk(i) => PartKind::Chunk { chunk_index: i },
            UnitId::Run | UnitId::Page(_) | UnitId::Range(_) => PartKind::Chunk { chunk_index: -1 },
        }
    }

    fn bail(errs: &[String]) -> anyhow::Error {
        test_anyhow!("failed: {}", errs.join("; "))
    }

    #[test]
    fn a_unit_that_fails_after_a_durable_part_still_records_it_then_bails() {
        let plan = test_plan();
        let mut summary = test_summary(&plan);
        let fan = FanIn::default();
        let part = synthetic_parts(1).remove(0);
        std::thread::scope(|s| {
            fan.spawn(s, UnitId::Chunk(0), || {
                fan.part(UnitId::Chunk(0), part);
                test_bail!("boom")
            });
        });
        let err = fan
            .finish(&plan, &mut summary, None, None, chunk_kind, bail)
            .unwrap_err();
        assert_eq!(err.to_string(), "failed: chunk 0: boom");
        assert_eq!(
            (summary.files_committed, summary.total_rows),
            (1, 100),
            "the durable part is counted"
        );
    }

    #[test]
    fn a_failed_state_write_fails_the_run_and_a_successful_one_does_not() {
        let fan = FanIn::default();
        fan.fail_on_err("chunk 2 state", Ok(()));
        fan.fail_on_err::<()>("chunk 3 state", Err(test_anyhow!("database is locked")));
        let errors: Vec<String> = inner(fan.errors)
            .iter()
            .map(|(label, e)| format!("{label}: {e:#}"))
            .collect();
        assert_eq!(
            errors,
            vec!["chunk 3 state: database is locked".to_string()]
        );
    }

    /// One worker refuses by code, another fails untyped: the run exits by the refusal's class and prints its code.
    #[test]
    fn a_coded_refusal_in_one_worker_decides_the_runs_exit_and_code() {
        let plan = test_plan();
        let mut summary = test_summary(&plan);
        let fan = FanIn::default();
        std::thread::scope(|s| {
            fan.spawn(s, UnitId::Range(1), || {
                Err(crate::error::coded(
                    crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
                    "pg: timestamp infinity has no reading",
                ))
            });
            fan.spawn(s, UnitId::Range(0), || test_bail!("connection refused"));
        });
        let err = fan
            .finish(&plan, &mut summary, None, None, chunk_kind, |errs| {
                crate::error::coded(crate::error::codes::RUN_UNITS_FAILED, errs.join("; "))
            })
            .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        assert_eq!(
            format!("{err:#}"),
            "range 0: connection refused; range 1: pg: timestamp infinity has no reading",
            "every unit's cause, once, in label order"
        );
    }

    /// One coded unit failure reads as the aggregate always did: the runner's line, then the unit's cause.
    #[test]
    fn one_coded_unit_failure_keeps_the_aggregate_text() {
        let plan = test_plan();
        let mut summary = test_summary(&plan);
        let fan = FanIn::default();
        fan.fail_unit(
            UnitId::Range(3),
            crate::error::coded(
                crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
                "page 2: t",
            ),
        );
        let err = fan
            .finish(&plan, &mut summary, None, None, chunk_kind, bail)
            .unwrap_err();
        assert_eq!(format!("{err:#}"), "failed: range 3: page 2: t");
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    }

    /// Of an integrity, an internal and a refusal failure the integrity one decides, as for child exports.
    #[test]
    fn the_most_stop_worthy_coded_unit_failure_decides() {
        let plan = test_plan();
        let mut summary = test_summary(&plan);
        let fan = FanIn::default();
        fan.fail_unit(
            UnitId::Chunk(0),
            crate::error::coded(crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE, "r"),
        );
        fan.fail_unit(
            UnitId::Chunk(1),
            crate::error::coded(crate::error::codes::DEST_PART_ROWS_MISMATCH, "i"),
        );
        fan.fail_unit(
            UnitId::Chunk(2),
            crate::error::coded(crate::error::codes::INTERNAL_RUN_INVARIANT, "x"),
        );
        let err = fan
            .finish(&plan, &mut summary, None, None, chunk_kind, bail)
            .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_PART_ROWS_MISMATCH", 3);
    }

    /// Untyped unit failures keep the caller's aggregate: its code, its class, its text in label order.
    #[test]
    fn untyped_unit_failures_keep_the_callers_aggregate() {
        let plan = test_plan();
        let mut summary = test_summary(&plan);
        let fan = FanIn::default();
        fan.fail_unit(UnitId::Chunk(1), test_anyhow!("bang"));
        fan.fail_unit(UnitId::Chunk(0), test_anyhow!("boom"));
        let err = fan
            .finish(&plan, &mut summary, None, None, chunk_kind, |errs| {
                crate::error::coded(crate::error::codes::RUN_UNITS_FAILED, errs.join("; "))
            })
            .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_RUN_UNITS_FAILED", 1);
        assert_eq!(format!("{err:#}"), "chunk 0: boom; chunk 1: bang");
    }

    #[test]
    fn a_panicking_worker_is_counted_finished_and_fails_the_run_instead_of_the_process() {
        let plan = test_plan();
        let mut summary = test_summary(&plan);
        let fan = FanIn::default();
        let part = synthetic_parts(1).remove(0);
        std::thread::scope(|s| {
            fan.spawn(s, UnitId::Range(1), || {
                fan.part(UnitId::Chunk(1), part);
                panic!("kaput")
            });
            fan.spawn(s, UnitId::Range(2), || Ok(()));
        });
        assert_eq!(
            fan.finished().load(Ordering::Relaxed),
            2,
            "the governor's exit count sees both"
        );
        let err = fan
            .finish(&plan, &mut summary, None, None, chunk_kind, bail)
            .unwrap_err();
        assert_eq!(
            format!("{err:#}"),
            "failed: range 1: worker panicked: kaput"
        );
        crate::error::assert_coded(&err, "RIVET_INTERNAL_RUN_INVARIANT", 6);
        assert_eq!(
            summary.files_committed, 1,
            "a part written before the panic is still counted"
        );
    }

    #[test]
    fn observations_reach_the_ledger_on_the_failure_path() {
        let plan = test_plan();
        let mut summary = test_summary(&plan);
        let fan = FanIn::default();
        let mut o = Observations::default();
        o.column_max_bytes.insert("name".into(), 42);
        fan.observe(o);
        fan.fail_unit(UnitId::Chunk(3), test_anyhow!("boom"));
        assert!(
            fan.finish(&plan, &mut summary, None, None, chunk_kind, bail)
                .is_err()
        );
        assert_eq!(
            summary.ledger.observed.column_max_bytes.get("name"),
            Some(&42)
        );
    }

    #[test]
    fn a_committed_unit_covers_its_parts_and_a_clean_run_returns_ok() {
        let plan = test_plan();
        let mut summary = test_summary(&plan);
        let fan = FanIn::default();
        for (i, p) in synthetic_parts(2).into_iter().enumerate() {
            fan.part(UnitId::Chunk(i64::try_from(i).unwrap()), p);
            fan.contribute(
                UnitId::Chunk(i64::try_from(i).unwrap()),
                UnitChecksums::default(),
            );
        }
        fan.finish(&plan, &mut summary, None, None, chunk_kind, bail)
            .unwrap();
        assert_eq!(summary.manifest_parts.len(), 2);
        let covered = &summary.ledger.integrity.covered_units;
        assert!(covered.contains(&UnitId::Chunk(0)) && covered.contains(&UnitId::Chunk(1)));
    }

    /// A run whose unit failed never reaches the `validate` verdict, even with every part written.
    #[test]
    fn a_failed_unit_leaves_the_validate_verdict_unreached() {
        let mut plan = test_plan();
        plan.validate = true;
        let mut summary = test_summary(&plan);
        let fan = FanIn::default();
        fan.part(UnitId::Chunk(0), synthetic_parts(1).remove(0));
        fan.fail_unit(UnitId::Chunk(1), test_anyhow!("part validation failed"));
        assert!(
            fan.finish(&plan, &mut summary, None, None, chunk_kind, bail)
                .is_err()
        );
        assert_eq!(summary.validated, None);
    }

    /// A clean drain under `validate` records the pass; without `validate` it records nothing.
    #[test]
    fn a_clean_drain_records_the_validate_verdict_only_when_asked() {
        for validate in [true, false] {
            let mut plan = test_plan();
            plan.validate = validate;
            let mut summary = test_summary(&plan);
            let fan = FanIn::default();
            fan.part(UnitId::Chunk(0), synthetic_parts(1).remove(0));
            fan.finish(&plan, &mut summary, None, None, chunk_kind, bail)
                .unwrap();
            assert_eq!(
                summary.validated,
                validate.then_some(true),
                "validate={validate}"
            );
        }
    }

    fn validations(summary: &RunSummary) -> usize {
        summary
            .journal
            .entries
            .iter()
            .filter(|e| matches!(e.event, RunEvent::ValidationResult { .. }))
            .count()
    }

    /// The checkpoint runs only after every part of the unit is recorded, then the verdict is journaled once.
    #[test]
    fn a_committed_unit_checkpoints_after_its_parts_are_recorded() {
        let mut plan = test_plan();
        plan.validate = true;
        let mut summary = test_summary(&plan);
        for n in 0..2 {
            let parts = synthetic_parts(2)
                .into_iter()
                .map(|mut p| {
                    p.file_name = format!("u{n}_{}", p.file_name);
                    p
                })
                .collect();
            commit_unit(
                &plan,
                &mut summary,
                None,
                UnitId::Chunk(n),
                parts,
                |_| PartKind::Chunk { chunk_index: 0 },
                Observations::default(),
                Ok(UnitChecksums::default()),
                |s| {
                    let recorded = 2 * (usize::try_from(n).unwrap() + 1);
                    assert_eq!(s.files_committed, recorded, "checkpoint before a part");
                    Ok(())
                },
            )
            .unwrap();
        }
        assert_eq!(summary.files_committed, 4);
        assert_eq!(summary.validated, Some(true));
        assert_eq!(validations(&summary), 1, "the verdict is journaled once");
        assert!(
            summary
                .ledger
                .integrity
                .covered_units
                .contains(&UnitId::Chunk(1))
        );
    }

    /// A failed unit records its durable parts and what it saw, then returns its own error.
    #[test]
    fn a_failed_unit_records_its_parts_and_skips_the_checkpoint() {
        let mut plan = test_plan();
        plan.validate = true;
        let mut summary = test_summary(&plan);
        let mut o = Observations::default();
        o.column_max_bytes.insert("name".into(), 7);
        let err = commit_unit(
            &plan,
            &mut summary,
            None,
            UnitId::Page(3),
            synthetic_parts(1),
            |_| PartKind::Chunk { chunk_index: 3 },
            o,
            Err(test_anyhow!("part 1 failed")),
            |_| panic!("a failed unit must not checkpoint"),
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "part 1 failed");
        assert_eq!(summary.files_committed, 1);
        assert_eq!(summary.validated, None);
        assert!(summary.ledger.integrity.covered_units.is_empty());
        assert_eq!(
            summary.ledger.observed.column_max_bytes.get("name"),
            Some(&7)
        );
    }

    /// An empty chunk journals its completion and checkpoints without a verdict.
    #[test]
    fn an_empty_unit_checkpoints_and_only_a_chunk_journals_its_completion() {
        for (unit, journaled) in [(UnitId::Chunk(5), 1), (UnitId::Run, 0)] {
            let mut plan = test_plan();
            plan.validate = true;
            let mut summary = test_summary(&plan);
            let mut checkpointed = false;
            commit_unit(
                &plan,
                &mut summary,
                None,
                unit,
                Vec::new(),
                |_| PartKind::Chunk { chunk_index: 5 },
                Observations::default(),
                Ok(UnitChecksums::default()),
                |_| {
                    checkpointed = true;
                    Ok(())
                },
            )
            .unwrap();
            let completed = summary
                .journal
                .entries
                .iter()
                .filter(|e| {
                    matches!(
                        e.event,
                        RunEvent::ChunkCompleted {
                            chunk_index: 5,
                            rows: 0,
                            file_name: None
                        }
                    )
                })
                .count();
            assert_eq!((completed, checkpointed), (journaled, true), "{unit:?}");
            assert_eq!(
                summary.validated, None,
                "{unit:?}: an empty unit validated nothing"
            );
        }
    }
}
