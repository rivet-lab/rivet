//! **Layer: Execution** - the read-unit driver (ADR-0042 D1): the one order a unit is read, sealed and committed in.

use super::RunSummary;
use super::commit::{PartKind, UnitId};
use super::sink::{ExportSink, PipelinedSink};
use crate::error::Result;
use crate::plan::ResolvedRunPlan;
use crate::source::{self, Source};
use crate::state::StateStore;

/// A crash point of the unit order: variant `X` is the hook `after_<x>` of `RIVET_TEST_PANIC_AT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UnitPhase {
    /// The source stream is drained and the writer is not finished.
    SourceRead,
    /// A part is durable at the destination and not yet in the manifest.
    FileWrite,
    /// The part is in the manifest and the cursor is not advanced.
    ManifestUpdate,
    /// The cursor is advanced and the run's last metric is not written.
    CursorCommit,
}

impl UnitPhase {
    /// The `RIVET_TEST_PANIC_AT` hook of this phase.
    const fn hook(self) -> &'static str {
        match self {
            UnitPhase::SourceRead => "after_source_read",
            UnitPhase::FileWrite => "after_file_write",
            UnitPhase::ManifestUpdate => "after_manifest_update",
            UnitPhase::CursorCommit => "after_cursor_commit",
        }
    }

    /// Whether a run can be parked here by `RIVET_TEST_BLOCK_AT`.
    const fn blocks(self) -> bool {
        match self {
            UnitPhase::SourceRead => true,
            UnitPhase::FileWrite => false,
            UnitPhase::ManifestUpdate => false,
            UnitPhase::CursorCommit => false,
        }
    }

    /// Reach this phase: every test hook armed for it fires here, and nowhere else.
    pub(super) fn reach(self) {
        #[cfg(test)]
        reached::note(self);
        crate::test_hook::maybe_panic_at(self.hook());
        if self.blocks() {
            crate::test_hook::maybe_block_at(self.hook());
        }
    }
}

/// What a sealed unit leaves for its runner: the last cursor value its sink saw.
pub(super) struct SealedUnit {
    pub(super) last_cursor_value: Option<String>,
}

/// Read one whole-run unit through `src` and commit its parts; `None` when the source held no row.
pub(super) fn drive_unit(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    request: &source::ExportRequest<'_>,
) -> Result<Option<SealedUnit>> {
    let mut sink = read_into_sink(src, plan, request)?;

    UnitPhase::SourceRead.reach();

    sink.finish_writer()?;

    sink.drain_observations_into(&mut summary.ledger);

    log::info!(
        "export '{}': {} rows written",
        plan.export_name,
        sink.total_rows
    );

    if sink.total_rows == 0 {
        log::info!("export '{}': no data to export", plan.export_name);
        return Ok(None);
    }

    let frame = super::frame::RunnerFrame::open(plan)?;
    let (dest, ext) = (frame.dest, frame.ext);
    let ext = ext.as_str();

    let stamp = seeded!(
        "part-named-by-the-clock",
        chrono::Utc::now().format("%Y%m%d_%H%M%S_%3f").to_string(),
        super::summary::run_scoped_stamp(&summary.run_id, &plan.export_name)
    );

    if seeded!("cursor-stored-before-the-part-is-written", true, false)
        && let (Some(v), Some(st)) = (&sink.last_cursor_value, state)
    {
        st.update_with_column(&plan.progress_key(), v)?;
    }
    let (parts, wrote) = super::commit::write_sink_parts(
        dest.as_ref(),
        &mut sink,
        plan.validate.then_some(plan.format),
        |idx, count| part_file_name(&plan.export_name, &stamp, idx, count, ext),
    );
    let checksums = wrote.map(|()| sink.take_checksums());
    super::fan_in::commit_unit(
        plan,
        summary,
        state,
        UnitId::Run,
        parts,
        |part_index| PartKind::File { part_index },
        Default::default(),
        checksums,
        |_| Ok(()),
    )?;

    Ok(Some(SealedUnit {
        last_cursor_value: sink.last_cursor_value,
    }))
}

/// Stream the request's rows into a sink, the pipelined writer when it is on; a failed read is refused by code where a code fits.
fn read_into_sink(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    request: &source::ExportRequest<'_>,
) -> Result<ExportSink> {
    let refuse = |e| refuse_an_incomparable_cursor(e, request.cursor, plan);
    if PipelinedSink::enabled() {
        let mut psink = PipelinedSink::spawn(plan)?;
        let export_result = src.export(request, &mut psink);
        let sink = psink.finish()?;
        export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
        Ok(sink)
    } else {
        let mut sink = ExportSink::new(plan)?;
        let export_result = src.export(request, &mut sink);
        export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
        Ok(sink)
    }
}

/// A part's file name, `<export>_<run stamp>`: a `_part<N>` suffix whenever the run seals more than one part.
fn part_file_name(
    export: &str,
    stamp: &str,
    part_idx: usize,
    part_count: usize,
    ext: &str,
) -> String {
    if part_count > 1 {
        format!("{export}_{stamp}_part{part_idx}.{ext}")
    } else {
        format!("{export}_{stamp}.{ext}")
    }
}

/// `err` as `RIVET_CONFIG_CURSOR_COLUMN_CASE` when the base query names the cursor column only in another case.
fn refuse_a_cursor_case_miss(
    err: anyhow::Error,
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
) -> anyhow::Error {
    let Some(cursor) = plan.strategy.cursor_extract_column() else {
        return err;
    };
    let Ok(columns) = src.type_mappings(&plan.base_query, &plan.column_overrides) else {
        return err;
    };
    let names: Vec<&str> = columns.iter().map(|c| c.column_name.as_str()).collect();
    match seeded!(
        "cursor-case-uncoded",
        Ok(()),
        crate::types::refuse_cursor_case_miss(cursor, &names)
    ) {
        Err(refusal) => refusal,
        Ok(()) => err,
    }
}

/// `err` as `RIVET_STATE_CURSOR_INCOMPARABLE` when the source refused to convert a value while a stored cursor was compared.
fn refuse_an_incomparable_cursor(
    err: anyhow::Error,
    cursor: Option<&crate::types::CursorState>,
    plan: &ResolvedRunPlan,
) -> anyhow::Error {
    let Some(value) = cursor.and_then(|c| c.last_cursor_value.as_deref()) else {
        return err;
    };
    if seeded!(
        "cursor-of-another-type-uncoded",
        true,
        !crate::error::retry::is_value_conversion(&err)
    ) {
        return err;
    }
    let column = plan
        .strategy
        .incremental_plan()
        .map(|p| p.column_for_storage_extract().to_string())
        .unwrap_or_default();
    let export = &plan.export_name;
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::STATE_CURSOR_INCOMPARABLE,
        format!(
            "export '{export}': the source refused the query that compares `{column}` with the stored \
             cursor `{value}`: {err:#}\n  \
             If `{value}` is not a value of `{column}` (the state was edited, or the column changed \
             type), every run stops here.\n  \
             Hint: `rivet state reset -c <config> --export {export}` starts `{column}` over with a full \
             pass."
        ),
    ))
}

/// The phases a thread reached, in order, for the tests that grade the unit order.
#[cfg(test)]
pub(super) mod reached {
    use super::UnitPhase;
    use std::cell::RefCell;

    thread_local! {
        static TRACE: RefCell<Vec<UnitPhase>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) fn note(phase: UnitPhase) {
        TRACE.with(|t| t.borrow_mut().push(phase));
    }

    /// Take and clear this thread's trace.
    pub(in crate::pipeline) fn take() -> Vec<UnitPhase> {
        TRACE.with(|t| std::mem::take(&mut *t.borrow_mut()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::test_support::test_plan;
    use std::collections::BTreeSet;

    /// The next phase of the chain `every_phase` walks; exhaustive, so a new variant must join it.
    const fn after(phase: UnitPhase) -> Option<UnitPhase> {
        match phase {
            UnitPhase::SourceRead => Some(UnitPhase::FileWrite),
            UnitPhase::FileWrite => Some(UnitPhase::ManifestUpdate),
            UnitPhase::ManifestUpdate => Some(UnitPhase::CursorCommit),
            UnitPhase::CursorCommit => None,
        }
    }

    fn every_phase() -> Vec<UnitPhase> {
        let mut all = vec![UnitPhase::SourceRead];
        while let Some(next) = all.last().copied().and_then(after) {
            all.push(next);
        }
        all
    }

    /// The hook names the env-surface pin list declares for the unit driver under `call`.
    fn pinned_hooks(call: &str) -> BTreeSet<String> {
        let pins = include_str!("../../tests/offline/harness_env_hygiene_guard.rs");
        let prefix = format!("\"src/pipeline/unit_driver.rs {call} \\\"");
        pins.lines()
            .filter_map(|l| l.trim().strip_prefix(prefix.as_str()))
            .filter_map(|rest| rest.split_once("\\\"").map(|(name, _)| name.to_string()))
            .collect()
    }

    #[test]
    fn a_phase_hook_is_the_env_pin_the_crash_cells_arm_and_only_the_pinned_parking_phase_parks() {
        let phases = every_phase();
        let hooks: Vec<&str> = phases.iter().map(|p| p.hook()).collect();
        let named: BTreeSet<String> = hooks.iter().map(|h| (*h).to_string()).collect();
        assert_eq!(
            named.len(),
            hooks.len(),
            "one distinct hook per phase: {hooks:?}"
        );
        assert_eq!(
            named,
            pinned_hooks("maybe_panic_at"),
            "the hooks are the pinned panic points"
        );
        let parking = pinned_hooks("maybe_block_at");
        assert!(
            parking.is_subset(&named),
            "a parking point is a phase hook: {parking:?}"
        );
        for phase in phases {
            assert_eq!(
                phase.blocks(),
                parking.contains(phase.hook()),
                "{phase:?} parks exactly when its hook is a pinned block point"
            );
        }
    }

    #[test]
    fn only_a_multi_part_run_suffixes_its_part_names() {
        assert_eq!(part_file_name("t", "ts", 0, 1, "parquet"), "t_ts.parquet");
        assert_eq!(
            part_file_name("t", "ts", 0, 2, "parquet"),
            "t_ts_part0.parquet"
        );
        assert_eq!(
            part_file_name("t", "ts", 2, 3, "parquet"),
            "t_ts_part2.parquet"
        );
    }

    #[test]
    fn only_a_conversion_error_over_a_stored_cursor_is_refused_by_code() {
        let plan = test_plan();
        let cursor = crate::types::CursorState {
            export_name: "orders".into(),
            last_cursor_value: Some("abc".into()),
            last_run_at: None,
            cursor_column: None,
        };
        let code = |e: &anyhow::Error| {
            e.downcast_ref::<crate::error::CodedError>()
                .map(|c| c.code())
        };
        let conversion = || anyhow::anyhow!("ORA-01722: invalid number");
        let refused = refuse_an_incomparable_cursor(conversion(), Some(&cursor), &plan);
        assert_eq!(code(&refused), Some("RIVET_STATE_CURSOR_INCOMPARABLE"));
        assert!(
            refused.to_string().contains("rivet state reset"),
            "{refused}"
        );
        let other = refuse_an_incomparable_cursor(
            anyhow::anyhow!("ORA-00942: table or view does not exist"),
            Some(&cursor),
            &plan,
        );
        assert_eq!(code(&other), None);
        assert_eq!(other.to_string(), "ORA-00942: table or view does not exist");
        let first_run = refuse_an_incomparable_cursor(conversion(), None, &plan);
        assert_eq!(code(&first_run), None);
    }
}
